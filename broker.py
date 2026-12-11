"""Terminal 1: Start the asyncio TCP message broker (and optional FastAPI dashboard)."""

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

import uvicorn

from message_broker.broker import MessageBroker
from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_server import AsyncTCPBrokerServer
from message_broker.web import create_web_app


async def _run(args: argparse.Namespace) -> None:
    store = SQLiteMessageStore(args.db)
    broker = MessageBroker(
        store=store,
        scheduler_strategy=args.scheduler,
        max_queue_size=args.max_queue_size,
        visibility_timeout=args.visibility_timeout,
        base_retry_delay=args.retry_delay,
    )
    tcp_server = AsyncTCPBrokerServer(broker=broker, host=args.host, port=args.port)
    await tcp_server.start()
    print(
        f"[broker] TCP socket server listening on {args.host}:{tcp_server.bound_port} "
        f"(scheduler={args.scheduler}, db={args.db}, recovered={broker.stats()['tracked_total']})"
    )

    try:
        if args.http_port > 0:
            web_app = create_web_app(
                broker_host=args.host,
                broker_port=tcp_server.bound_port,
                dedup_db_path=":memory:",
            )
            uv_cfg = uvicorn.Config(
                web_app,
                host=args.host,
                port=args.http_port,
                log_level="warning",
            )
            http_server = uvicorn.Server(uv_cfg)
            print(f"[broker] FastAPI simulation UI running at http://{args.host}:{args.http_port}/")
            await http_server.serve()
        else:
            await tcp_server.serve_forever()
    finally:
        await tcp_server.close()
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the asyncio TCP message broker.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--http-port", type=int, default=8080, help="0 disables FastAPI UI")
    parser.add_argument("--db", default="broker_state.db")
    parser.add_argument("--scheduler", choices=["fifo", "priority"], default="priority")
    parser.add_argument("--max-queue-size", type=int, default=1000)
    parser.add_argument("--visibility-timeout", type=float, default=5.0)
    parser.add_argument("--retry-delay", type=float, default=0.5)
    args = parser.parse_args()

    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        print("\n[broker] Shutdown complete.")


if __name__ == "__main__":
    main()
