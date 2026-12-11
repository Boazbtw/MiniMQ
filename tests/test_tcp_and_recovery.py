import asyncio
from pathlib import Path

import pytest

from message_broker.broker import MessageBroker
from message_broker.models import Priority
from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_client import AsyncBrokerClient, BrokerClientError
from message_broker.tcp_server import AsyncTCPBrokerServer
from message_broker.worker_engine import AsyncWorker


async def test_tcp_broker_multi_worker_scaling_and_idempotency(tmp_path: Path) -> None:
    broker_store = SQLiteMessageStore(tmp_path / "tcp_broker.db")
    dedup_store = SQLiteMessageStore(tmp_path / "worker_dedup.db")
    broker = MessageBroker(
        broker_store,
        scheduler_strategy="priority",
        max_queue_size=50,
        visibility_timeout=2.0,
        base_retry_delay=0.05,
    )
    server = AsyncTCPBrokerServer(broker, host="127.0.0.1", port=0, reap_interval=0.05)
    await server.start()

    executed_keys: list[str] = []

    async def recording_handler(msg: dict[str, object]) -> None:
        executed_keys.append(str(msg["idempotency_key"]))
        await asyncio.sleep(0.01)

    try:
        async with (
            AsyncBrokerClient("127.0.0.1", server.bound_port) as producer,
            AsyncBrokerClient("127.0.0.1", server.bound_port) as c1,
            AsyncBrokerClient("127.0.0.1", server.bound_port) as c2,
        ):
            # Submit 6 tasks including duplicate idempotency_key to verify worker idempotency
            for idx in range(5):
                await producer.publish(
                    "send_email",
                    payload={"seq": idx},
                    priority=Priority.NORMAL,
                    idempotency_key=f"order-key-{idx}",
                )
            await producer.publish(
                "send_email",
                payload={"seq": 0, "duplicate": True},
                priority=Priority.URGENT,
                idempotency_key="order-key-0",
            )

            w1 = AsyncWorker("w1", c1, dedup_store, handler=recording_handler, poll_interval=0.02)
            w2 = AsyncWorker("w2", c2, dedup_store, handler=recording_handler, poll_interval=0.02)

            async def drain(worker: AsyncWorker) -> None:
                while True:
                    res = await worker.step_once()
                    if res is None:
                        break

            await asyncio.gather(drain(w1), drain(w2))

            stats = await producer.stats()
            assert stats["completed"] == 6
            assert stats["pending"] == 0
            # Handler executed only 5 unique times despite 6 brokered deliveries
            assert len(executed_keys) == 5
            assert w1.deduplicated_count + w2.deduplicated_count == 1

            with pytest.raises(BrokerClientError, match="UNKNOWN_OP"):
                await producer.request({"op": "NO_SUCH_OP"})
    finally:
        await server.close()
        dedup_store.close()
        broker_store.close()


async def test_tcp_failure_retry_to_dlq_and_replay(tmp_path: Path) -> None:
    broker_store = SQLiteMessageStore(tmp_path / "dlq_broker.db")
    dedup_store = SQLiteMessageStore(tmp_path / "dlq_dedup.db")
    broker = MessageBroker(
        broker_store,
        visibility_timeout=2.0,
        base_retry_delay=0.02,
    )
    server = AsyncTCPBrokerServer(broker, host="127.0.0.1", port=0, reap_interval=0.02)
    await server.start()

    try:
        async with AsyncBrokerClient("127.0.0.1", server.bound_port) as client:
            msg = await client.publish(
                "send_email",
                payload={"simulate_failure": True},
                max_retries=2,
            )
            worker = AsyncWorker("w-fail", client, dedup_store, poll_interval=0.02)

            # Attempt 1 -> RETRY_WAIT
            r1 = await worker.step_once()
            assert r1 is not None and r1["status"] == "RETRY_WAIT"
            await asyncio.sleep(0.08)

            # Attempt 2 -> DLQ
            r2 = await worker.step_once()
            assert r2 is not None and r2["status"] == "DLQ"
            dlq = await client.list_dlq()
            assert len(dlq) == 1 and dlq[0]["id"] == msg["id"]

            replayed = await client.replay_dlq(msg["id"])
            assert replayed == 1
            pending = await client.list_pending()
            assert len(pending) == 1
    finally:
        await server.close()
        dedup_store.close()
        broker_store.close()
