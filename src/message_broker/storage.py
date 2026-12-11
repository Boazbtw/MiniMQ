"""SQLite persistence layer for durable message queues and idempotent consumers."""

import json
import sqlite3
import time
from pathlib import Path

from message_broker.models import Message, MessageStatus, Priority


class SQLiteMessageStore:
    """Durable SQLite store using WAL mode for broker state and idempotency keys."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id TEXT PRIMARY KEY,
                    task_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    max_retries INTEGER NOT NULL,
                    seq_no INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    available_at REAL NOT NULL,
                    lease_expires_at REAL,
                    worker_id TEXT,
                    last_error TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_keys (
                    idempotency_key TEXT PRIMARY KEY,
                    message_id TEXT NOT NULL,
                    processed_at REAL NOT NULL
                )
                """
            )

    def save_message(self, msg: Message) -> None:
        """Insert or update a message record in SQLite."""
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO messages (
                    id, task_type, payload_json, priority, idempotency_key,
                    status, attempts, max_retries, seq_no, created_at,
                    available_at, lease_expires_at, worker_id, last_error
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    status = excluded.status,
                    attempts = excluded.attempts,
                    available_at = excluded.available_at,
                    lease_expires_at = excluded.lease_expires_at,
                    worker_id = excluded.worker_id,
                    last_error = excluded.last_error
                """,
                (
                    msg.id,
                    msg.task_type,
                    json.dumps(msg.payload),
                    int(msg.priority),
                    msg.idempotency_key,
                    msg.status.value,
                    msg.attempts,
                    msg.max_retries,
                    msg.seq_no,
                    msg.created_at,
                    msg.available_at,
                    msg.lease_expires_at,
                    msg.worker_id,
                    msg.last_error,
                ),
            )

    def load_all_messages(self) -> list[Message]:
        """Load all persisted messages ordered by sequence number."""
        rows = self._conn.execute("SELECT * FROM messages ORDER BY seq_no ASC").fetchall()
        result: list[Message] = []
        for row in rows:
            result.append(
                Message(
                    id=str(row["id"]),
                    task_type=str(row["task_type"]),
                    payload=dict(json.loads(str(row["payload_json"]))),
                    priority=Priority(int(row["priority"])),
                    idempotency_key=str(row["idempotency_key"]),
                    status=MessageStatus(str(row["status"])),
                    attempts=int(row["attempts"]),
                    max_retries=int(row["max_retries"]),
                    seq_no=int(row["seq_no"]),
                    created_at=float(row["created_at"]),
                    available_at=float(row["available_at"]),
                    lease_expires_at=(
                        float(row["lease_expires_at"])
                        if row["lease_expires_at"] is not None
                        else None
                    ),
                    worker_id=str(row["worker_id"]) if row["worker_id"] is not None else None,
                    last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                )
            )
        return result

    def clear_all(self) -> None:
        """Delete all messages and idempotency records (used for simulation resets)."""
        with self._conn:
            self._conn.execute("DELETE FROM messages")
            self._conn.execute("DELETE FROM processed_keys")

    def mark_processed_if_new(self, idempotency_key: str, message_id: str) -> bool:
        """Atomically record ``idempotency_key``. Returns True if newly recorded."""
        try:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO processed_keys (idempotency_key, message_id, processed_at)
                    VALUES (?, ?, ?)
                    """,
                    (idempotency_key, message_id, time.time()),
                )
            return True
        except sqlite3.IntegrityError:
            return False

    def is_processed(self, idempotency_key: str) -> bool:
        """Return True if ``idempotency_key`` was already processed by a worker."""
        row = self._conn.execute(
            "SELECT 1 FROM processed_keys WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        return row is not None

    def unmark_processed(self, idempotency_key: str) -> None:
        """Remove an idempotency claim if task execution failed and must be retried."""
        with self._conn:
            self._conn.execute(
                "DELETE FROM processed_keys WHERE idempotency_key = ?",
                (idempotency_key,),
            )

    def close(self) -> None:
        """Close the SQLite connection."""
        self._conn.close()
