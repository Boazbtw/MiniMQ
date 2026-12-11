"""FastAPI e-commerce producer API and interactive Mini Message Broker dashboard."""

import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Query, status
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from message_broker.models import Priority
from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_client import AsyncBrokerClient, BrokerClientError
from message_broker.worker_engine import AsyncWorker

_TEMPLATE_PATH = Path(__file__).resolve().parent / "templates" / "dashboard.html"


class OrderCreateRequest(BaseModel):
    """E-commerce checkout request triggering 4 async background operations."""

    customer_email: str = Field(default="customer@example.com")
    item_sku: str = Field(default="SKU-LAPTOP-01")
    quantity: int = Field(default=1, ge=1, le=100)
    urgent: bool = False


class TaskPublishRequest(BaseModel):
    """Direct task submission payload."""

    task_type: str = Field(min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=int(Priority.NORMAL), ge=0, le=3)
    max_retries: int = Field(default=3, ge=1, le=10)


def create_web_app(
    broker_host: str = "127.0.0.1",
    broker_port: int = 9000,
    dedup_db_path: str = ":memory:",
) -> FastAPI:
    """Create a FastAPI gateway talking to the asyncio TCP broker."""
    app = FastAPI(
        title="MiniMQ — Async TCP Message Broker & E-Commerce Producer API",
        version="0.1.0",
    )
    sim_dedup = SQLiteMessageStore(dedup_db_path)
    dashboard_html = _TEMPLATE_PATH.read_text(encoding="utf-8")

    def _client() -> AsyncBrokerClient:
        return AsyncBrokerClient(host=broker_host, port=broker_port)

    @app.get("/", response_class=HTMLResponse, tags=["ui"])
    async def dashboard() -> str:
        return dashboard_html

    @app.post("/orders", status_code=status.HTTP_202_ACCEPTED, tags=["ecommerce"])
    async def place_order(order: OrderCreateRequest) -> dict[str, Any]:
        """Accept an e-commerce order and enqueue 4 async background tasks over TCP."""
        order_id = f"ord-{uuid4().hex[:8]}"
        prio = Priority.URGENT if order.urgent else Priority.NORMAL
        started = time.perf_counter()

        operations = [
            ("update_inventory", Priority.HIGH if not order.urgent else Priority.URGENT),
            ("generate_invoice", prio),
            ("send_email", prio),
            ("notify_delivery", prio),
        ]
        enqueued: list[dict[str, Any]] = []
        try:
            async with _client() as client:
                for task_type, task_prio in operations:
                    msg = await client.publish(
                        task_type=task_type,
                        payload={
                            "order_id": order_id,
                            "customer_email": order.customer_email,
                            "item_sku": order.item_sku,
                            "quantity": order.quantity,
                        },
                        priority=task_prio,
                        idempotency_key=f"{order_id}:{task_type}",
                    )
                    enqueued.append(msg)
        except BrokerClientError as exc:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS
                if exc.code == "QUEUE_FULL"
                else status.HTTP_400_BAD_REQUEST,
                detail=exc.detail,
            ) from exc

        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        return {
            "order_id": order_id,
            "status": "accepted",
            "enqueue_ms": elapsed_ms,
            "enqueued_tasks": enqueued,
        }

    @app.post("/tasks", status_code=status.HTTP_202_ACCEPTED, tags=["tasks"])
    async def publish_task(req: TaskPublishRequest) -> dict[str, Any]:
        """Publish an arbitrary background task to the TCP broker."""
        try:
            async with _client() as client:
                return await client.publish(
                    task_type=req.task_type,
                    payload=req.payload,
                    priority=Priority(req.priority),
                    max_retries=req.max_retries,
                )
        except BrokerClientError as exc:
            code = (
                status.HTTP_429_TOO_MANY_REQUESTS
                if exc.code == "QUEUE_FULL"
                else status.HTTP_400_BAD_REQUEST
            )
            raise HTTPException(status_code=code, detail=exc.detail) from exc

    @app.get("/stats", tags=["broker"])
    async def stats() -> dict[str, Any]:
        async with _client() as client:
            return await client.stats()

    @app.get("/messages", tags=["broker"])
    async def search_messages(
        q: str | None = Query(default=None),
        status_filter: str | None = Query(default=None, alias="status"),
    ) -> list[dict[str, Any]]:
        async with _client() as client:
            return await client.search(query=q, status=status_filter)

    @app.get("/dlq", tags=["dlq"])
    async def list_dlq() -> list[dict[str, Any]]:
        async with _client() as client:
            return await client.list_dlq()

    @app.post("/dlq/replay", tags=["dlq"])
    async def replay_dlq(message_id: str | None = None) -> dict[str, int]:
        async with _client() as client:
            replayed = await client.replay_dlq(message_id=message_id)
            return {"replayed": replayed}

    @app.post("/worker/step", tags=["simulation"])
    async def worker_step() -> dict[str, Any]:
        async with _client() as client:
            worker = AsyncWorker(
                worker_id="sim-ui-worker",
                client=client,
                dedup_store=sim_dedup,
            )
            outcome = await worker.step_once()
            return outcome or {"status": "EMPTY"}

    @app.post("/reset", tags=["simulation"])
    async def reset() -> dict[str, str]:
        async with _client() as client:
            await client.reset()
        sim_dedup.clear_all()
        return {"status": "reset"}

    return app
