# MiniMQ — Async TCP Message Broker

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.11+" />
  <img src="https://img.shields.io/badge/AsyncIO-TCP%20Sockets-009688?style=for-the-badge&logo=python&logoColor=white" alt="AsyncIO TCP" />
  <img src="https://img.shields.io/badge/FastAPI-0.115%2B-009485?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/SQLite-WAL%20Mode-003B57?style=for-the-badge&logo=sqlite&logoColor=white" alt="SQLite WAL" />
  <img src="https://img.shields.io/badge/Ruff-Passing-D7FF64?style=for-the-badge&logo=ruff&logoColor=black" alt="Ruff" />
  <img src="https://img.shields.io/badge/MyPy-Strict-2A6DB2?style=for-the-badge" alt="MyPy Strict" />
  <img src="https://img.shields.io/badge/Coverage-92%25-2EA44F?style=for-the-badge&logo=pytest&logoColor=white" alt="Coverage 92%" />
</p>

From-scratch **asyncio TCP Message Broker** in Python demonstrating Data Structures & Algorithms, OOP polymorphism, non-blocking TCP sockets (newline-delimited JSON), SQLite WAL durability, distributed reliability patterns, and a **FastAPI** e-commerce order producer & interactive simulation UI.

---

## Architecture

```mermaid
flowchart TB
    classDef client fill:#1e3a8a,stroke:#60a5fa,color:#ffffff,stroke-width:2px
    classDef gateway fill:#0f766e,stroke:#2dd4bf,color:#ffffff,stroke-width:2px
    classDef broker fill:#581c87,stroke:#c084fc,color:#ffffff,stroke-width:2px
    classDef storage fill:#7c2d12,stroke:#fb923c,color:#ffffff,stroke-width:2px
    classDef worker fill:#14532d,stroke:#4ade80,color:#ffffff,stroke-width:2px

    UI["Browser Simulation UI / HTTP Client"]:::client
    GW["FastAPI Gateway (web.py)<br/>POST /orders -> 4 async tasks<br/>HTTP :8080"]:::gateway
    PROD["Terminal 3: producer.py<br/>order / publish / stats / search / dlq / replay"]:::client
    BROKER["Terminal 1: broker.py<br/>AsyncTCPBrokerServer (:9000) + MessageBroker<br/>FIFOScheduler (deque) | PriorityScheduler (min-heap)<br/>Hash Map Index (dict) | Retry Heap | Lease Reaper | DLQ"]:::broker
    DB[("SQLiteMessageStore<br/>broker_state.db (WAL)<br/>Crash Recovery")]:::storage
    W1["Terminal 2: worker.py (xN)<br/>AsyncWorker + default_ecommerce_handler"]:::worker
    DEDUP[("SQLite Dedup Store<br/>worker_dedup.db<br/>processed_keys")]:::storage

    UI <-->|"HTTP / JSON"| GW
    GW -->|"asyncio TCP (NDJSON)"| BROKER
    PROD -->|"asyncio TCP (NDJSON)"| BROKER
    BROKER <-->|"WAL Persistence"| DB
    BROKER <-->|"CONSUME / ACK / NACK"| W1
    W1 <-->|"Atomic Idempotency Claim"| DEDUP
```

---

## Message Lifecycle & Runtime Flow

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer / FastAPI
    participant B as MessageBroker (TCP :9000)
    participant S as SQLite (WAL)
    participant W as AsyncWorker

    P->>B: PUBLISH (task_type, payload, priority, idempotency_key)
    alt active_total >= max_queue_size
        B-->>P: QUEUE_FULL (HTTP 429)
    else capacity available
        B->>S: INSERT message (PENDING)
        B-->>P: ok=true, message
    end

    loop Every poll_interval (0.2s)
        W->>B: CONSUME (worker_id)
        B->>B: Reap expired leases & due retries
        B->>S: UPDATE status=IN_FLIGHT, lease_expires_at
        B-->>W: Leased message (or null)
    end

    W->>W: Claim idempotency_key in worker_dedup.db
    alt Already processed
        W->>B: ACK (message_id)
    else New key & handler succeeds
        W->>B: ACK (message_id)
        B->>S: UPDATE status=ACKED
    else Handler fails or lease expires
        W->>W: Unmark idempotency_key
        W->>B: NACK (message_id, error)
        alt attempts < max_retries
            B->>S: UPDATE status=RETRY_WAIT (exp. backoff)
        else attempts >= max_retries
            B->>S: UPDATE status=DLQ
        end
    end
```

### State Transitions

```mermaid
stateDiagram-v2
    [*] --> PENDING: PUBLISH
    PENDING --> IN_FLIGHT: CONSUME (lease granted)
    IN_FLIGHT --> ACKED: ACK
    IN_FLIGHT --> RETRY_WAIT: NACK / lease expired (attempts < max_retries)
    RETRY_WAIT --> PENDING: Reaper (available_at <= now)
    IN_FLIGHT --> DLQ: NACK / lease expired (attempts >= max_retries)
    DLQ --> PENDING: REPLAY_DLQ (attempts reset to 0)
    ACKED --> [*]
```

---

## Capabilities & DSA / System Design Mapping

| Capability | Implementation | Complexity / Guarantee |
| --- | --- | --- |
| **FIFO Queue** | `FIFOScheduler` (`collections.deque`) | `O(1)` enqueue & dequeue |
| **Priority Queue** | `PriorityScheduler` (`heapq` min-heap on `(priority, seq_no)`) | `O(log n)` urgent-first (`0=URGENT` .. `3=LOW`) with FIFO tie-breaking |
| **Hash Map Index** | `MessageBroker._index` (`dict[str, Message]`) | `O(1)` lookup for `ACK`, `NACK`, `get_message` |
| **Retry Backoff** | `MessageBroker._retry_heap` (`heapq` on `available_at`) | Exponential delay `base_retry_delay * 2^(attempt - 1)` |
| **Polymorphism** | `Scheduler` ABC (`FIFOScheduler`, `PriorityScheduler`) | Swappable scheduling policy via `--scheduler` |
| **Persistence** | `SQLiteMessageStore` (`WAL` mode) | Survives broker restarts; un-ACKed `IN_FLIGHT` tasks re-queued on startup |
| **Reliability** | `visibility_timeout` lease reaper + `ACK`/`NACK` | At-least-once delivery even if a worker crashes |
| **Idempotency** | `processed_keys` atomic claim in `AsyncWorker` | Duplicate deliveries skip side effects |
| **Backpressure** | `max_queue_size` guard on `publish()` | Rejects overflow (`pending + in_flight + retry_wait`) with `QUEUE_FULL` / HTTP `429` |
| **Dead-Letter Queue** | `MessageStatus.DLQ` + `replay_dlq()` | Isolates poison tasks after `max_retries`; supports single or bulk replay |
| **TCP Wire Protocol** | Newline-delimited JSON (`protocol.py`) | Max `1 MiB` (`1048576` bytes) per frame |

---

## Setup & Running the 3-Terminal TCP Demo

### Prerequisites
- **Python 3.11+** (`requires-python = ">=3.11"` in `pyproject.toml`)
- **[`uv`](https://docs.astral.sh/uv/)** package manager

```bash
uv sync --extra dev
```

### Terminal 1 — Start the `asyncio` TCP Broker (+ FastAPI UI on `:8080`)
```bash
uv run python broker.py --port 9000 --http-port 8080 --scheduler priority --max-queue-size 100
```
Open `http://127.0.0.1:8080/` for the interactive simulation dashboard (submit e-commerce orders or urgent tasks, search pending items, step workers, simulate failures, and replay DLQ). Pass `--http-port 0` to run TCP-only without FastAPI.

### Terminal 2 — Start One or More Consumer Workers
```bash
uv run python worker.py --port 9000 --worker-id worker-1
# Start a second worker in another terminal for horizontal scaling:
uv run python worker.py --port 9000 --worker-id worker-2
```

### Terminal 3 — Submit Tasks & Inspect Queue via TCP Producer
```bash
# Submit an e-commerce order (enqueues update_inventory, generate_invoice, send_email, notify_delivery)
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

To test **crash recovery**: stop `broker.py` (`Ctrl+C`) while tasks remain `PENDING` or `IN_FLIGHT`, restart `broker.py` with the same `--db broker_state.db`, and run `producer.py stats`—persisted `PENDING` and un-ACKed `IN_FLIGHT` tasks are reloaded back into the active scheduler automatically.

---

## CLI Reference

### `broker.py`

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--host` | `str` | `127.0.0.1` | Bind address for TCP socket and FastAPI HTTP server |
| `--port` | `int` | `9000` | TCP broker listening port |
| `--http-port` | `int` | `8080` | FastAPI simulation UI port (`0` disables HTTP server) |
| `--db` | `str` | `broker_state.db` | SQLite database file path (WAL mode) |
| `--scheduler` | `fifo \| priority` | `priority` | Queue scheduling policy |
| `--max-queue-size` | `int` | `1000` | Max active messages (`pending + in_flight + retry_wait`) |
| `--visibility-timeout` | `float` | `5.0` | Lease duration (seconds) before an un-ACKed task is reclaimed |
| `--retry-delay` | `float` | `0.5` | Base delay (seconds) for exponential retry backoff |

### `worker.py`

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--host` | `str` | `127.0.0.1` | Broker TCP host |
| `--port` | `int` | `9000` | Broker TCP port |
| `--worker-id` | `str` | `worker-<6-hex>` | Unique consumer identifier |
| `--dedup-db` | `str` | `worker_dedup.db` | SQLite database path for `processed_keys` idempotency table |
| `--poll-interval` | `float` | `0.2` | Sleep interval (seconds) when queue is empty |
| `--fail-rate` | `float` | `0.0` | Random failure injection probability (`0.0`–`1.0`) for chaos testing |

### `producer.py`

Global flags: `--host` (default `127.0.0.1`), `--port` (default `9000`).

| Subcommand | Flags / Arguments | Description |
| --- | --- | --- |
| `order` | `--email` (default `buyer@example.com`) | Enqueues 4 e-commerce tasks (`update_inventory`, `generate_invoice`, `send_email`, `notify_delivery`) |
| `publish <task>` | `--priority` (`urgent\|high\|normal\|low`, default `normal`), `--max-retries` (default `3`), `--fail` | Publishes a single task (`--fail` sets `payload.simulate_failure=true`) |
| `stats` | — | Prints live broker counters JSON |
| `search` | `--query`, `--status` | Searches tracked messages by ID/task/payload/status |
| `dlq` | — | Lists Dead-Letter Queue messages |
| `replay` | `--message-id` (optional) | Replays one DLQ message or all DLQ messages |

---

## FastAPI HTTP Endpoints (`web.py`)

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/` | Interactive HTML simulation dashboard |
| `POST` | `/orders` | Enqueue 4 e-commerce tasks (`202 Accepted`, `429` if queue full) |
| `POST` | `/tasks` | Publish an arbitrary task (`202 Accepted`, `429` if queue full) |
| `GET` | `/stats` | Live broker counters (`pending`, `in_flight`, `retry_wait`, `completed`, `dlq`, `active_total`, `tracked_total`) |
| `GET` | `/messages` | Search messages (`?q=...&status=...`) |
| `GET` | `/dlq` | List DLQ messages |
| `POST` | `/dlq/replay` | Replay one (`?message_id=...`) or all DLQ messages |
| `POST` | `/worker/step` | Execute one `sim-ui-worker` step (`:memory:` dedup store) |
| `POST` | `/reset` | Clear all broker and simulation dedup state |

---

## Environment, Security & Real-World Caveats

- **Environment Variables / IAM / Docker:** MiniMQ uses **no environment variables**, **no cloud IAM/permissions**, and includes **no Dockerfile/Docker Compose**—it is configured entirely via CLI flags and runs locally over `127.0.0.1` using local SQLite files.
- **In-Memory Index Growth:** `MessageBroker._index` keeps all tracked messages (including `ACKED`) in memory for `O(1)` lookup and `/messages` search until `reset()` is called.
- **No TLS or Auth:** The raw TCP socket server and FastAPI UI have no authentication or encryption; bind to `127.0.0.1` (default) or run behind a trusted network/reverse proxy.
- **Worker Reconnection & Polling:** `worker.py` polls every `--poll-interval` (`0.2s`) when idle and does not automatically reconnect if `broker.py` restarts (`ConnectionError` exits the worker process).
- **Dedup Store Scope:** Multiple `worker.py` processes on the same host share `worker_dedup.db` by default, whereas the FastAPI `/worker/step` simulator uses an isolated `:memory:` dedup store.

---

## Verification

```bash
uv run ruff check .
uv run mypy src/
uv run pytest --cov=message_broker --cov-report=term-missing --cov-fail-under=90
```

- **Lint & Types:** `ruff check .` and `mypy src/` (strict mode) pass with zero issues.
- **Tests:** 6/6 passed (`tests/test_schedulers_broker.py`, `tests/test_tcp_and_recovery.py`, `tests/test_web.py`).
- **Coverage:** **92%** (`92.24%`) across `src/message_broker/`.
