"""Terminal 2: Start an asyncio TCP consumer worker."""

import argparse
import asyncio
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from message_broker.storage import SQLiteMessageStore
from message_broker.tcp_client import AsyncBrokerClient
from message_broker.worker_engine import AsyncWorker, default_ecommerce_handler


async def _run(args: argparse.Namespace) -> None:
    store = SQLiteMessageStore(args.dedup_db)
    async with AsyncBrokerClient(host=args.host, port=args.port) as client:

        async def logging_handler(msg: dict[str, object]) -> None:
            print(
                f"[{args.worker_id}] Processing {msg['task_type']} "
                f"(id={msg['id']}, prio={msg['priority_name']}, attempt={msg['attempts']})"
            )
            await default_ecommerce_handler(msg)
            print(f"[{args.worker_id}] Completed {msg['id']}")

        worker = AsyncWorker(
            worker_id=args.worker_id,
            client=client,
            dedup_store=store,
            handler=logging_handler,
            poll_interval=args.poll_interval,
            fail_rate=args.fail_rate,
        )
        print(f"[{args.worker_id}] Connected to broker at {args.host}:{args.port}")
        try:
            await worker.run_forever()
        finally:
            store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Start an asyncio TCP worker.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--worker-id", default=f"worker-{uuid4().hex[:6]}")
    parser.add_argument("--dedup-db", default="worker_dedup.db")
    parser.add_argument("--poll-interval", type=float, default=0.2)
    parser.add_argument("--fail-rate", type=float, default=0.0)
    args = parser.parse_args()

    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        print(f"\n[{args.worker_id}] Stopped.")


if __name__ == "__main__":
    main()
