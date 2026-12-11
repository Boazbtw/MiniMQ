# MiniMQ — Async TCP Message Broker

From-scratch **asyncio TCP Message Broker** in Python demonstrating Data Structures & Algorithms, OOP polymorphism, non-blocking TCP sockets, SQLite durability, distributed reliability patterns, and a **FastAPI** e-commerce order producer & interactive simulation UI.

---

## Architecture

```text
+----------------------------------+         HTTP / JSON          +----------------------------------+
| Browser Simulation UI / Client   | <--------------------------> | FastAPI Gateway (web.py)         |
+----------------------------------+                              | POST /orders -> 4 async tasks    |
                                                                  +----------------+-----------------+
                                                                                   |
+----------------------------------+                                  asyncio TCP sockets (JSON lines)
| Terminal 3: producer.py          | ----------------------------------------------+
| Submit orders, urgent tasks,     |                                               |
| search, inspect & replay DLQ     |                                               v
+----------------------------------+                              +----------------------------------+
                                                                  | Terminal 1: broker.py            |
                                                                  | AsyncTCPBrokerServer +           |
                                                                  | MessageBroker                    |
                                                                  | - FIFOScheduler (deque)          |
                                                                  | - PriorityScheduler (min-heap)   |
                                                                  | - Hash Map Index (dict)          |
                                                                  | - Retry Heap (exp. backoff)      |
                                                                  | - Visibility Timeout Reaper      |
                                                                  | - Backpressure & DLQ             |
                                                                  +----------------+-----------------+
                                                                                   |
                                                                     WAL SQLite    |   asyncio TCP
                                                                    persistence    |   CONSUME / ACK / NACK
                                                                                   v
+----------------------------------+                              +----------------------------------+
| Terminal 2: worker.py (xN)       | <----------------------------+ SQLiteMessageStore               |
| Idempotent consumers (dedup DB)  |                              | (crash recovery across restarts) |
+----------------------------------+                              +----------------------------------+
```

---

## Setup & Running the 3-Terminal TCP Demo

Requires Python 3.11+ and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync --extra dev
```

### Terminal 1 — Start the `asyncio` TCP Broker (+ FastAPI UI on `:8080`)
```bash
uv run python broker.py --port 9000 --http-port 8080 --scheduler priority --max-queue-size 100
```
Open `http://127.0.0.1:8080/` for the interactive simulation dashboard (submit e-commerce orders or urgent tasks, search pending items, step workers, simulate failures, and replay DLQ).

### Terminal 2 — Start One or More Consumer Workers
```bash
uv run python worker.py --port 9000 --worker-id worker-1
# Start a second worker in another terminal for horizontal scaling:
uv run python worker.py --port 9000 --worker-id worker-2
```

### Terminal 3 — Submit Tasks & Inspect Queue via TCP Producer
```bash
# Submit an e-commerce order (enqueues inventory, invoice, email, delivery tasks)
uv run python producer.py order --email buyer@example.com

# Submit an urgent task that preempts normal priority tasks
uv run python producer.py publish urgent_notification --priority urgent

# Submit a failing task to observe exponential backoff retries -> DLQ
uv run python producer.py publish send_email --fail --max-retries 2

# Search pending/tracked messages, inspect stats, or replay DLQ
uv run python producer.py stats
uv run python producer.py search --query invoice
uv run python producer.py dlq
uv run python producer.py replay
```

To test **crash recovery**: stop `broker.py` (`Ctrl+C`) while tasks remain `PENDING` or `IN_FLIGHT`, restart `broker.py` with the same `--db broker_state.db`, and run `producer.py stats`—persisted pending and un-ACKed in-flight tasks are reloaded back into the active scheduler automatically.

---

## DSA, OOP & System Design Mapping

| Concept | Implementation | Complexity / Guarantee |
| --- | --- | --- |
| FIFO Queue | `FIFOScheduler` (`collections.deque`) | $O(1)$ enqueue & dequeue |
| Priority Queue | `PriorityScheduler` (`heapq` min-heap on `(priority, seq_no)`) | $O(\log n)$ urgent-first with FIFO tie-breaking |
| Hash Map Index | `MessageBroker._index` (`dict[str, Message]`) | $O(1)$ lookup for `ACK`, `NACK`, `get_message` |
| Retry Backoff | `MessageBroker._retry_heap` (`heapq` on `available_at`) | Exponential delay `base * 2^(attempt - 1)` |
| Polymorphism | `Scheduler` ABC (`FIFOScheduler`, `PriorityScheduler`) | Swappable scheduling policy via `--scheduler` |
| Persistence | `SQLiteMessageStore` (`WAL` mode) | Survives broker restarts; un-ACKed `IN_FLIGHT` re-queued |
| Reliability | `visibility_timeout` lease reaper + `ACK`/`NACK` | At-least-once delivery even if a worker crashes |
| Idempotency | `processed_keys` atomic claim in `AsyncWorker` | Duplicate deliveries skip side effects |
| Backpressure | `max_queue_size` guard on `publish()` | Rejects overflow with `QUEUE_FULL` / HTTP `429` |
| Dead-Letter Queue | `MessageStatus.DLQ` + `replay_dlq()` | Isolates poison tasks after `max_retries` |

---

## Verification

```bash
uv run ruff check .
uv run mypy src/
uv run pytest --cov=message_broker --cov-report=term-missing --cov-fail-under=90
```

- **Tests:** 6/6 passed (`tests/test_schedulers_broker.py`, `tests/test_tcp_and_recovery.py`, `tests/test_web.py`)
- **Coverage:** **92.24%** across `src/message_broker/` (`storage.py` 100%, `models.py` 97%, `tcp_client.py` 97%, `broker.py` 95%, `schedulers.py` 94%, `web.py` 94%).
