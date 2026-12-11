"""Encapsulated MessageBroker managing queues, retries, DLQ, backpressure, and recovery."""

import heapq
import threading
import time
from collections.abc import Callable
from typing import Any

from message_broker.models import Message, MessageStatus, Priority
from message_broker.schedulers import Scheduler, build_scheduler
from message_broker.storage import SQLiteMessageStore


class BackpressureError(Exception):
    """Raised when the broker active queue reaches ``max_queue_size``."""


class MessageNotFoundError(Exception):
    """Raised when referencing a message ID not tracked by the broker."""


class MessageBroker:
    """Thread-safe, durable message broker with polymorphic scheduling and DLQ."""

    def __init__(
        self,
        store: SQLiteMessageStore,
        scheduler_strategy: str = "priority",
        max_queue_size: int = 1000,
        visibility_timeout: float = 5.0,
        base_retry_delay: float = 0.5,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if max_queue_size <= 0:
            raise ValueError("max_queue_size must be positive")
        if visibility_timeout <= 0:
            raise ValueError("visibility_timeout must be positive")

        self._store = store
        self._scheduler_strategy = scheduler_strategy
        self._scheduler: Scheduler = build_scheduler(scheduler_strategy)
        self._max_queue_size = max_queue_size
        self._visibility_timeout = visibility_timeout
        self._base_retry_delay = base_retry_delay
        self._clock = clock
        self._lock = threading.RLock()

        # Hash map for O(1) lookup by message ID across all states
        self._index: dict[str, Message] = {}
        self._in_flight: dict[str, Message] = {}
        self._dlq: dict[str, Message] = {}
        self._retry_heap: list[tuple[float, int, str]] = []
        self._seq_counter = 0
        self._completed_count = 0

        self._recover()

    def _recover(self) -> None:
        """Rehydrate queues from SQLite on broker startup (crash recovery)."""
        with self._lock:
            records = self._store.load_all_messages()
            max_seq = 0
            for msg in records:
                max_seq = max(max_seq, msg.seq_no)
                self._index[msg.id] = msg

                if msg.status == MessageStatus.ACKED:
                    self._completed_count += 1
                elif msg.status == MessageStatus.DLQ:
                    self._dlq[msg.id] = msg
                elif msg.status == MessageStatus.RETRY_WAIT:
                    heapq.heappush(self._retry_heap, (msg.available_at, msg.seq_no, msg.id))
                elif msg.status in (MessageStatus.PENDING, MessageStatus.IN_FLIGHT):
                    # Any message that was IN_FLIGHT when the broker crashed had no ACK:
                    # recover it back to PENDING for at-least-once delivery.
                    msg.status = MessageStatus.PENDING
                    msg.lease_expires_at = None
                    msg.worker_id = None
                    self._store.save_message(msg)
                    self._scheduler.enqueue(msg)

            self._seq_counter = max_seq

    def _active_count(self) -> int:
        return len(self._scheduler) + len(self._in_flight) + len(self._retry_heap)

    def publish(
        self,
        task_type: str,
        payload: dict[str, Any] | None = None,
        priority: Priority = Priority.NORMAL,
        max_retries: int = 3,
        idempotency_key: str | None = None,
    ) -> Message:
        """Enqueue a new message; raises BackpressureError if queue capacity is full."""
        with self._lock:
            if self._active_count() >= self._max_queue_size:
                raise BackpressureError(
                    f"Broker queue full ({self._active_count()}/{self._max_queue_size})"
                )

            now = self._clock()
            self._seq_counter += 1
            msg = Message(
                task_type=task_type,
                payload=dict(payload or {}),
                priority=priority,
                max_retries=max_retries,
                seq_no=self._seq_counter,
                created_at=now,
                available_at=now,
            )
            if idempotency_key is not None:
                msg.idempotency_key = idempotency_key

            self._index[msg.id] = msg
            self._store.save_message(msg)
            self._scheduler.enqueue(msg)
            return msg

    def consume(self, worker_id: str) -> Message | None:
        """Lease the next ready message to ``worker_id`` or return None if empty."""
        with self._lock:
            self.reap_expired_and_retries()
            msg = self._scheduler.dequeue()
            if msg is None:
                return None

            now = self._clock()
            msg.status = MessageStatus.IN_FLIGHT
            msg.attempts += 1
            msg.worker_id = worker_id
            msg.lease_expires_at = now + self._visibility_timeout
            self._in_flight[msg.id] = msg
            self._store.save_message(msg)
            return msg

    def ack(self, message_id: str) -> Message:
        """Acknowledge successful completion of an IN_FLIGHT message."""
        with self._lock:
            msg = self._index.get(message_id)
            if msg is None:
                raise MessageNotFoundError(f"Unknown message {message_id!r}")

            if msg.status == MessageStatus.ACKED:
                return msg

            self._in_flight.pop(message_id, None)
            msg.status = MessageStatus.ACKED
            msg.lease_expires_at = None
            msg.last_error = None
            self._completed_count += 1
            self._store.save_message(msg)
            return msg

    def nack(self, message_id: str, error: str | None = None) -> Message:
        """Handle failed delivery: schedule exponential backoff retry or move to DLQ."""
        with self._lock:
            msg = self._index.get(message_id)
            if msg is None:
                raise MessageNotFoundError(f"Unknown message {message_id!r}")

            self._in_flight.pop(message_id, None)
            msg.lease_expires_at = None
            msg.last_error = error or "worker_failure"

            if msg.attempts >= msg.max_retries:
                msg.status = MessageStatus.DLQ
                self._dlq[msg.id] = msg
                self._store.save_message(msg)
                return msg

            delay = self._base_retry_delay * (2 ** max(0, msg.attempts - 1))
            msg.status = MessageStatus.RETRY_WAIT
            msg.available_at = self._clock() + delay
            self._store.save_message(msg)
            heapq.heappush(self._retry_heap, (msg.available_at, msg.seq_no, msg.id))
            return msg

    def reap_expired_and_retries(self) -> int:
        """Promote due retry tasks and reclaim expired in-flight leases."""
        moved = 0
        with self._lock:
            now = self._clock()

            while self._retry_heap and self._retry_heap[0][0] <= now:
                _avail, _seq, msg_id = heapq.heappop(self._retry_heap)
                msg = self._index.get(msg_id)
                if msg is not None and msg.status == MessageStatus.RETRY_WAIT:
                    msg.status = MessageStatus.PENDING
                    msg.worker_id = None
                    self._store.save_message(msg)
                    self._scheduler.enqueue(msg)
                    moved += 1

            expired_ids = [
                msg_id
                for msg_id, msg in self._in_flight.items()
                if msg.lease_expires_at is not None and msg.lease_expires_at <= now
            ]
            for msg_id in expired_ids:
                self.nack(msg_id, error="visibility_timeout_expired")
                moved += 1

        return moved

    def get_message(self, message_id: str) -> Message | None:
        """O(1) hash-map lookup for any message by ID."""
        with self._lock:
            return self._index.get(message_id)

    def search(
        self,
        query: str | None = None,
        status: MessageStatus | None = None,
    ) -> list[Message]:
        """Search messages by substring (ID, task_type, payload) and/or status."""
        with self._lock:
            needle = query.strip().lower() if query else ""
            results: list[Message] = []
            for msg in self._index.values():
                if status is not None and msg.status != status:
                    continue
                if needle:
                    haystack = f"{msg.id} {msg.task_type} {msg.payload} {msg.status.value}".lower()
                    if needle not in haystack:
                        continue
                results.append(msg)
            results.sort(key=lambda m: (int(m.priority), m.seq_no))
            return results

    def list_pending(self) -> list[Message]:
        """Return ordered pending messages currently in the active scheduler."""
        with self._lock:
            return self._scheduler.snapshot()

    def list_dlq(self) -> list[Message]:
        """Return all messages currently in the Dead-Letter Queue."""
        with self._lock:
            return sorted(self._dlq.values(), key=lambda m: m.seq_no)

    def replay_dlq(self, message_id: str | None = None) -> int:
        """Re-enqueue one DLQ message (or all DLQ messages) with reset attempts."""
        with self._lock:
            targets = [message_id] if message_id is not None else list(self._dlq.keys())
            replayed = 0
            for mid in targets:
                msg = self._dlq.get(mid)
                if msg is None:
                    continue
                if self._active_count() >= self._max_queue_size:
                    raise BackpressureError("Cannot replay DLQ: broker queue is full")
                del self._dlq[mid]
                msg.status = MessageStatus.PENDING
                msg.attempts = 0
                msg.last_error = None
                msg.worker_id = None
                msg.available_at = self._clock()
                self._store.save_message(msg)
                self._scheduler.enqueue(msg)
                replayed += 1
            return replayed

    def reset(self) -> None:
        """Clear all in-memory and SQLite state (used by interactive simulator)."""
        with self._lock:
            self._scheduler.clear()
            self._index.clear()
            self._in_flight.clear()
            self._dlq.clear()
            self._retry_heap.clear()
            self._seq_counter = 0
            self._completed_count = 0
            self._store.clear_all()

    def stats(self) -> dict[str, Any]:
        """Return live operational counters and queue depth metrics."""
        with self._lock:
            return {
                "scheduler": self._scheduler_strategy,
                "max_queue_size": self._max_queue_size,
                "pending": len(self._scheduler),
                "in_flight": len(self._in_flight),
                "retry_wait": len(self._retry_heap),
                "completed": self._completed_count,
                "dlq": len(self._dlq),
                "active_total": self._active_count(),
                "tracked_total": len(self._index),
            }
