from pathlib import Path

import httpx

from message_broker.broker import MessageBroker
from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_server import AsyncTCPBrokerServer
from message_broker.web import create_web_app


async def test_fastapi_ecommerce_orders_and_simulation_endpoints(tmp_path: Path) -> None:
    store = SQLiteMessageStore(tmp_path / "web_broker.db")
    broker = MessageBroker(store, max_queue_size=20, base_retry_delay=0.01)
    server = AsyncTCPBrokerServer(broker, host="127.0.0.1", port=0, reap_interval=0.05)
    await server.start()

    try:
        app = create_web_app(broker_host="127.0.0.1", broker_port=server.bound_port)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as http:
            home = await http.get("/")
            assert home.status_code == 200
            assert "MiniMQ" in home.text

            order_resp = await http.post(
                "/orders",
                json={"customer_email": "boaz@example.com", "item_sku": "SKU-9", "quantity": 2},
            )
            assert order_resp.status_code == 202
            body = order_resp.json()
            assert len(body["enqueued_tasks"]) == 4

            stats = (await http.get("/stats")).json()
            assert stats["pending"] == 4

            filtered = (await http.get("/messages", params={"q": "generate_invoice"})).json()
            assert len(filtered) == 1

            step1 = (await http.post("/worker/step")).json()
            assert step1["status"] == "ACKED"

            # Publish a failing task (max_retries=1) -> step moves directly to DLQ
            await http.post(
                "/tasks",
                json={
                    "task_type": "send_email",
                    "priority": 0,
                    "max_retries": 1,
                    "payload": {"simulate_failure": True},
                },
            )
            step_fail = (await http.post("/worker/step")).json()
            assert step_fail["status"] == "DLQ"
            assert len((await http.get("/dlq")).json()) == 1
            assert (await http.post("/dlq/replay")).json()["replayed"] == 1

            reset_resp = await http.post("/reset")
            assert reset_resp.status_code == 200
            assert (await http.get("/stats")).json()["tracked_total"] == 0
    finally:
        await server.close()
        store.close()
