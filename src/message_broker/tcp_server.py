"""Asyncio TCP socket server exposing MessageBroker operations."""

import asyncio
import contextlib
from typing import Any

from message_broker.broker import BackpressureError, MessageBroker, MessageNotFoundError
from message_broker.models import MessageStatus, Priority
from message_broker.protocol import MAX_FRAME_BYTES, ProtocolError, read_frame, write_frame


class AsyncTCPBrokerServer:
    """Non-blocking asyncio TCP server wrapping a durable MessageBroker."""

    def __init__(
        self,
        broker: MessageBroker,
        host: str = "127.0.0.1",
        port: int = 9000,
        reap_interval: float = 0.1,
    ) -> None:
        self.broker = broker
        self.host = host
        self.port = port
        self._reap_interval = reap_interval
        self._async_lock = asyncio.Lock()
        self._server: asyncio.Server | None = None
        self._reaper_task: asyncio.Task[None] | None = None

    @property
    def bound_port(self) -> int:
        """Return the actual bound TCP port (useful when started with port=0)."""
        if self._server is None or not self._server.sockets:
            return self.port
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        """Bind TCP socket and launch the background retry/lease reaper."""
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
            limit=MAX_FRAME_BYTES,
        )
        self._reaper_task = asyncio.create_task(self._reaper_loop())

    async def _reaper_loop(self) -> None:
        while True:
            await asyncio.sleep(self._reap_interval)
            async with self._async_lock:
                self.broker.reap_expired_and_retries()

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            while True:
                try:
                    req = await read_frame(reader)
                except ProtocolError as exc:
                    await write_frame(
                        writer, {"ok": False, "error": "BAD_FRAME", "detail": str(exc)}
                    )
                    break

                if req is None:
                    break

                resp = await self._dispatch(req)
                await write_frame(writer, resp)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def _dispatch(self, req: dict[str, Any]) -> dict[str, Any]:
        op = str(req.get("op", "")).upper()
        async with self._async_lock:
            try:
                if op == "PUBLISH":
                    msg = self.broker.publish(
                        task_type=str(req["task_type"]),
                        payload=dict(req.get("payload") or {}),
                        priority=Priority(int(req.get("priority", Priority.NORMAL))),
                        max_retries=int(req.get("max_retries", 3)),
                        idempotency_key=(
                            str(req["idempotency_key"])
                            if req.get("idempotency_key") is not None
                            else None
                        ),
                    )
                    return {"ok": True, "message": msg.to_dict()}

                if op == "CONSUME":
                    worker_id = str(req.get("worker_id", "anonymous-worker"))
                    consumed = self.broker.consume(worker_id)
                    return {
                        "ok": True,
                        "message": consumed.to_dict() if consumed is not None else None,
                    }

                if op == "ACK":
                    acked = self.broker.ack(str(req["message_id"]))
                    return {"ok": True, "message": acked.to_dict()}

                if op == "NACK":
                    nacked = self.broker.nack(
                        str(req["message_id"]),
                        error=str(req["error"]) if req.get("error") is not None else None,
                    )
                    return {"ok": True, "message": nacked.to_dict()}

                if op == "STATS":
                    return {"ok": True, "stats": self.broker.stats()}

                if op == "SEARCH":
                    raw_status = req.get("status")
                    status_filter = MessageStatus(str(raw_status)) if raw_status else None
                    matches = self.broker.search(
                        query=str(req["query"]) if req.get("query") is not None else None,
                        status=status_filter,
                    )
                    return {"ok": True, "messages": [m.to_dict() for m in matches]}

                if op == "LIST_PENDING":
                    pending = self.broker.list_pending()
                    return {"ok": True, "messages": [m.to_dict() for m in pending]}

                if op == "LIST_DLQ":
                    dlq = self.broker.list_dlq()
                    return {"ok": True, "messages": [m.to_dict() for m in dlq]}

                if op == "REPLAY_DLQ":
                    msg_id = str(req["message_id"]) if req.get("message_id") is not None else None
                    count = self.broker.replay_dlq(msg_id)
                    return {"ok": True, "replayed": count}

                if op == "RESET":
                    self.broker.reset()
                    return {"ok": True}

                return {"ok": False, "error": "UNKNOWN_OP", "detail": f"Unsupported op {op!r}"}
            except BackpressureError as exc:
                return {"ok": False, "error": "QUEUE_FULL", "detail": str(exc)}
            except MessageNotFoundError as exc:
                return {"ok": False, "error": "NOT_FOUND", "detail": str(exc)}
            except (KeyError, ValueError, TypeError) as exc:
                return {"ok": False, "error": "BAD_REQUEST", "detail": str(exc)}

    async def serve_forever(self) -> None:
        """Start the server and block until cancelled."""
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def close(self) -> None:
        """Stop background reaper and close the TCP server."""
        if self._reaper_task is not None:
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reaper_task
            self._reaper_task = None

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
