"""Asyncio idempotent consumer worker processing tasks over TCP sockets."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any

from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_client import AsyncBrokerClient

TaskHandler = Callable[[dict[str, Any]], Awaitable[None]]


async def default_ecommerce_handler(message: dict[str, Any]) -> None:
    """Default async handler simulating e-commerce order side effects."""
    payload = dict(message.get("payload") or {})
    if payload.get("simulate_failure"):
        raise RuntimeError(f"Simulated failure on {message['task_type']}")

    task_type = str(message["task_type"])
    delays = {
        "send_email": 0.05,
        "generate_invoice": 0.08,
        "update_inventory": 0.04,
        "notify_delivery": 0.05,
        "process_image": 0.1,
        "urgent_notification": 0.02,
    }
    await asyncio.sleep(delays.get(task_type, 0.03))


class AsyncWorker:
    """Idempotent consumer pulling tasks from the TCP broker and sending ACK/NACK."""

    def __init__(
        self,
        worker_id: str,
        client: AsyncBrokerClient,
        dedup_store: SQLiteMessageStore,
        handler: TaskHandler = default_ecommerce_handler,
        poll_interval: float = 0.1,
        fail_rate: float = 0.0,
    ) -> None:
        self.worker_id = worker_id
        self.client = client
        self.dedup_store = dedup_store
        self.handler = handler
        self.poll_interval = poll_interval
        self.fail_rate = fail_rate
        self.processed_count = 0
        self.deduplicated_count = 0
        self.failed_count = 0
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        """Signal the worker poll loop to stop gracefully."""
        self._stop_event.set()

    async def step_once(self) -> dict[str, Any] | None:
        """Pull and process at most one message. Returns outcome summary or None."""
        msg = await self.client.consume(self.worker_id)
        if msg is None:
            return None

        msg_id = str(msg["id"])
        idem_key = str(msg["idempotency_key"])

        # Atomic idempotency claim before executing side effects
        if not self.dedup_store.mark_processed_if_new(idem_key, msg_id):
            self.deduplicated_count += 1
            await self.client.ack(msg_id)
            return {"id": msg_id, "status": "DEDUPLICATED_ACK"}

        try:
            if self.fail_rate > 0 and random.random() < self.fail_rate:
                raise RuntimeError("Injected random worker failure")
            await self.handler(msg)
        except Exception as exc:
            self.dedup_store.unmark_processed(idem_key)
            self.failed_count += 1
            nacked = await self.client.nack(msg_id, error=str(exc))
            return {"id": msg_id, "status": nacked["status"], "error": str(exc)}

        self.processed_count += 1
        acked = await self.client.ack(msg_id)
        return {"id": msg_id, "status": acked["status"]}

    async def run_forever(self) -> None:
        """Continuously poll for messages until stopped."""
        while not self._stop_event.is_set():
            outcome = await self.step_once()
            if outcome is None:
                await asyncio.sleep(self.poll_interval)
