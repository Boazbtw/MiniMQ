from pathlib import Path

import pytest

from message_broker.broker import BackpressureError, MessageBroker, MessageNotFoundError
from message_broker.models import MessageStatus, Priority
from message_broker.schedulers import build_scheduler
from message_broker.storage import SQLiteMessageStore


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_fifo_vs_priority_scheduler_polymorphism(tmp_path: Path) -> None:
    fifo_store = SQLiteMessageStore(tmp_path / "fifo.db")
    prio_store = SQLiteMessageStore(tmp_path / "prio.db")
    try:
        fifo = MessageBroker(fifo_store, scheduler_strategy="fifo")
        prio = MessageBroker(prio_store, scheduler_strategy="priority")

        for b in (fifo, prio):
            b.publish("send_email", priority=Priority.NORMAL)
            b.publish("generate_invoice", priority=Priority.LOW)
            b.publish("urgent_notification", priority=Priority.URGENT)

        fifo_order = [fifo.consume("w1") for _ in range(3)]
        assert [m.task_type for m in fifo_order if m] == [
            "send_email",
            "generate_invoice",
            "urgent_notification",
        ]

        prio_order = [prio.consume("w1") for _ in range(3)]
        assert [m.task_type for m in prio_order if m] == [
            "urgent_notification",
            "send_email",
            "generate_invoice",
        ]

        with pytest.raises(ValueError, match="Unsupported scheduler"):
            build_scheduler("round_robin")
    finally:
        fifo_store.close()
        prio_store.close()


def test_backpressure_search_and_dlq_replay(tmp_path: Path) -> None:
    clock = FakeClock()
    store = SQLiteMessageStore(tmp_path / "bp.db")
    try:
        broker = MessageBroker(
            store,
            scheduler_strategy="priority",
            max_queue_size=2,
            visibility_timeout=5.0,
            base_retry_delay=1.0,
            clock=clock,
        )

        m1 = broker.publish("send_email", {"order": 1}, max_retries=2)
        m2 = broker.publish("generate_invoice", {"order": 2}, max_retries=2)

        with pytest.raises(BackpressureError, match="full"):
            broker.publish("process_image")

        # Search and O(1) lookup
        assert broker.get_message(m1.id) is m1
        assert [m.id for m in broker.search(query="invoice")] == [m2.id]
        assert len(broker.list_pending()) == 2

        # Fail m1 twice -> exponential backoff then DLQ
        leased1 = broker.consume("w1")
        assert leased1 is not None and leased1.id == m1.id
        after_first_fail = broker.nack(m1.id, error="smtp_timeout")
        assert after_first_fail.status == MessageStatus.RETRY_WAIT

        # Not due yet at +0.5s, due at +1.0s
        clock.advance(0.5)
        assert broker.reap_expired_and_retries() == 0
        clock.advance(0.5)
        assert broker.reap_expired_and_retries() == 1

        # Consume m1 again (m1 is seq_no 1, m2 is seq_no 2; same prio -> m1 first)
        leased2 = broker.consume("w1")
        assert leased2 is not None and leased2.id == m1.id
        dlq_msg = broker.nack(m1.id, error="smtp_down")
        assert dlq_msg.status == MessageStatus.DLQ
        assert len(broker.list_dlq()) == 1

        # Replay DLQ restores message with reset attempts
        assert broker.replay_dlq(m1.id) == 1
        assert len(broker.list_dlq()) == 0
        replayed = broker.consume("w2")
        assert replayed is not None and replayed.id == m1.id
        assert replayed.attempts == 1
        broker.ack(replayed.id)
        assert broker.stats()["completed"] == 1

        with pytest.raises(MessageNotFoundError):
            broker.ack("does-not-exist")
    finally:
        store.close()


def test_visibility_timeout_and_sqlite_crash_recovery(tmp_path: Path) -> None:
    clock = FakeClock()
    db_file = tmp_path / "durable.db"

    # First broker instance: publish 2 tasks, consume 1 (leave IN_FLIGHT), simulate crash
    store1 = SQLiteMessageStore(db_file)
    broker1 = MessageBroker(store1, visibility_timeout=2.0, base_retry_delay=0.5, clock=clock)
    t1 = broker1.publish("update_inventory", priority=Priority.HIGH, max_retries=3)
    t2 = broker1.publish("notify_delivery", priority=Priority.NORMAL, max_retries=3)
    leased = broker1.consume("crashed-worker")
    assert leased is not None and leased.id == t1.id
    assert leased.status == MessageStatus.IN_FLIGHT
    store1.close()

    # Restart broker from the same SQLite DB: both IN_FLIGHT and PENDING recover!
    store2 = SQLiteMessageStore(db_file)
    try:
        broker2 = MessageBroker(store2, visibility_timeout=2.0, base_retry_delay=0.5, clock=clock)
        stats = broker2.stats()
        assert stats["pending"] == 2
        assert stats["in_flight"] == 0

        # Visibility timeout reaper re-queues expired IN_FLIGHT lease (attempt=2 -> delay=1.0s)
        re_leased = broker2.consume("w-new")
        assert re_leased is not None and re_leased.id == t1.id
        clock.advance(2.1)
        assert broker2.reap_expired_and_retries() == 1
        clock.advance(1.0)
        assert broker2.reap_expired_and_retries() == 1

        # Both t1 and t2 can be consumed and ACKed
        c1 = broker2.consume("w-new")
        c2 = broker2.consume("w-new")
        assert {c1.id if c1 else None, c2.id if c2 else None} == {t1.id, t2.id}
    finally:
        store2.close()
