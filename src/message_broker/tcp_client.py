"""Asyncio TCP client for Producers, Workers, and the FastAPI gateway."""

import asyncio
import contextlib
from typing import Any

from message_broker.models import Priority
from message_broker.protocol import MAX_FRAME_BYTES, read_frame, write_frame


class BrokerClientError(Exception):
    """Raised when the TCP broker returns an error response."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


class AsyncBrokerClient:
    """Asyncio TCP client communicating with AsyncTCPBrokerServer."""

    def __init__(self, host: str = "127.0.0.1", port: int = 9000) -> None:
        self.host = host
        self.port = port
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._io_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Open a persistent TCP socket connection to the broker."""
        self._reader, self._writer = await asyncio.open_connection(
            self.host,
            self.port,
            limit=MAX_FRAME_BYTES,
        )

    async def close(self) -> None:
        """Close the underlying TCP socket."""
        if self._writer is not None:
            self._writer.close()
            with contextlib.suppress(Exception):
                await self._writer.wait_closed()
        self._reader = None
        self._writer = None

    async def __aenter__(self) -> "AsyncBrokerClient":
        await self.connect()
        return self

    async def __aexit__(self, *_args: object) -> None:
        await self.close()

    async def request(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Send one framed JSON command over TCP and wait for its response."""
        async with self._io_lock:
            if self._writer is None or self._reader is None:
                await self.connect()
            assert self._writer is not None and self._reader is not None
            await write_frame(self._writer, payload)
            resp = await read_frame(self._reader)
            if resp is None:
                raise ConnectionError("Broker closed the TCP connection")
            if not resp.get("ok"):
                raise BrokerClientError(
                    code=str(resp.get("error", "BROKER_ERROR")),
                    detail=str(resp.get("detail", "")),
                )
            return resp

    async def publish(
        self,
        task_type: str,
        payload: dict[str, Any] | None = None,
        priority: Priority = Priority.NORMAL,
        max_retries: int = 3,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        resp = await self.request(
            {
                "op": "PUBLISH",
                "task_type": task_type,
                "payload": payload or {},
                "priority": int(priority),
                "max_retries": max_retries,
                "idempotency_key": idempotency_key,
            }
        )
        return dict(resp["message"])

    async def consume(self, worker_id: str) -> dict[str, Any] | None:
        resp = await self.request({"op": "CONSUME", "worker_id": worker_id})
        msg = resp.get("message")
        return dict(msg) if msg is not None else None

    async def ack(self, message_id: str) -> dict[str, Any]:
        resp = await self.request({"op": "ACK", "message_id": message_id})
        return dict(resp["message"])

    async def nack(self, message_id: str, error: str | None = None) -> dict[str, Any]:
        resp = await self.request({"op": "NACK", "message_id": message_id, "error": error})
        return dict(resp["message"])

    async def stats(self) -> dict[str, Any]:
        resp = await self.request({"op": "STATS"})
        return dict(resp["stats"])

    async def search(
        self,
        query: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        resp = await self.request({"op": "SEARCH", "query": query, "status": status})
        return [dict(item) for item in resp["messages"]]

    async def list_pending(self) -> list[dict[str, Any]]:
        resp = await self.request({"op": "LIST_PENDING"})
        return [dict(item) for item in resp["messages"]]

    async def list_dlq(self) -> list[dict[str, Any]]:
        resp = await self.request({"op": "LIST_DLQ"})
        return [dict(item) for item in resp["messages"]]

    async def replay_dlq(self, message_id: str | None = None) -> int:
        resp = await self.request({"op": "REPLAY_DLQ", "message_id": message_id})
        return int(resp["replayed"])

    async def reset(self) -> None:
        await self.request({"op": "RESET"})
