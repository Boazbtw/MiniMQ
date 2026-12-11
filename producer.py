"""Terminal 3: Submit e-commerce orders, urgent tasks, and inspect broker over TCP."""

import argparse
import asyncio
import json
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from message_broker.models import Priority
from message_broker.tcp_client import AsyncBrokerClient


async def _run(args: argparse.Namespace) -> None:
    async with AsyncBrokerClient(host=args.host, port=args.port) as client:
        if args.command == "order":
            order_id = f"ord-{uuid4().hex[:8]}"
            tasks = [
                ("update_inventory", Priority.HIGH),
                ("generate_invoice", Priority.NORMAL),
                ("send_email", Priority.NORMAL),
                ("notify_delivery", Priority.NORMAL),
            ]
            for task_type, prio in tasks:
                msg = await client.publish(
                    task_type=task_type,
                    payload={"order_id": order_id, "email": args.email},
                    priority=prio,
                    idempotency_key=f"{order_id}:{task_type}",
                )
                print(f"Submitted {task_type} -> id={msg['id']} ({msg['priority_name']})")

        elif args.command == "publish":
            prio = Priority[args.priority.upper()]
            payload = {"simulate_failure": True} if args.fail else {}
            msg = await client.publish(
                task_type=args.task,
                payload=payload,
                priority=prio,
                max_retries=args.max_retries,
            )
            print(json.dumps(msg, indent=2))

        elif args.command == "stats":
            print(json.dumps(await client.stats(), indent=2))

        elif args.command == "search":
            matches = await client.search(query=args.query, status=args.status)
            print(json.dumps(matches, indent=2))

        elif args.command == "dlq":
            print(json.dumps(await client.list_dlq(), indent=2))

        elif args.command == "replay":
            count = await client.replay_dlq(message_id=args.message_id)
            print(f"Replayed {count} DLQ message(s).")


def main() -> None:
    parser = argparse.ArgumentParser(description="TCP Producer CLI for message-broker.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    sub = parser.add_subparsers(dest="command", required=True)

    order_p = sub.add_parser("order", help="Submit a 4-task e-commerce order workflow.")
    order_p.add_argument("--email", default="buyer@example.com")

    pub_p = sub.add_parser("publish", help="Publish a single task.")
    pub_p.add_argument("task")
    pub_p.add_argument("--priority", choices=["urgent", "high", "normal", "low"], default="normal")
    pub_p.add_argument("--max-retries", type=int, default=3)
    pub_p.add_argument("--fail", action="store_true", help="Mark task to fail for retry/DLQ demo.")

    sub.add_parser("stats", help="Print broker counters.")

    search_p = sub.add_parser("search", help="Search tracked/pending messages.")
    search_p.add_argument("--query", default=None)
    search_p.add_argument("--status", default=None)

    sub.add_parser("dlq", help="List Dead-Letter Queue messages.")

    rep_p = sub.add_parser("replay", help="Replay DLQ message(s).")
    rep_p.add_argument("--message-id", default=None)

    args = parser.parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
