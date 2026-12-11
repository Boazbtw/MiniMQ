"""Core domain models for messages, priorities, statuses, and broker metrics."""

import time
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum
from typing import Any
from uuid import uuid4


class Priority(IntEnum):
    """Message scheduling priority (lower integer = higher urgency)."""

    URGENT = 0
    HIGH = 1
    NORMAL = 2
    LOW = 3


class MessageStatus(StrEnum):
    """Lifecycle states of a brokered message."""

    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    RETRY_WAIT = "RETRY_WAIT"
    ACKED = "ACKED"
    DLQ = "DLQ"


@dataclass(slots=True)
class Message:
    """Encapsulated unit of work routed through the message broker."""

    task_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    priority: Priority = Priority.NORMAL
    id: str = field(default_factory=lambda: uuid4().hex[:12])
    idempotency_key: str = field(default_factory=lambda: uuid4().hex)
    status: MessageStatus = MessageStatus.PENDING
    attempts: int = 0
    max_retries: int = 3
    seq_no: int = 0
    created_at: float = field(default_factory=time.time)
    available_at: float = field(default_factory=time.time)
    lease_expires_at: float | None = None
    worker_id: str | None = None
    last_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize message fields into a JSON-compatible dictionary."""
        return {
            "id": self.id,
            "task_type": self.task_type,
            "payload": self.payload,
            "priority": int(self.priority),
            "priority_name": self.priority.name,
            "idempotency_key": self.idempotency_key,
            "status": self.status.value,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "seq_no": self.seq_no,
            "created_at": self.created_at,
            "available_at": self.available_at,
            "lease_expires_at": self.lease_expires_at,
            "worker_id": self.worker_id,
            "last_error": self.last_error,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Message":
        """Rehydrate a Message from a serialized dictionary."""
        return cls(
            id=str(data["id"]),
            task_type=str(data["task_type"]),
            payload=dict(data.get("payload", {})),
            priority=Priority(int(data.get("priority", Priority.NORMAL))),
            idempotency_key=str(data["idempotency_key"]),
            status=MessageStatus(str(data.get("status", MessageStatus.PENDING.value))),
            attempts=int(data.get("attempts", 0)),
            max_retries=int(data.get("max_retries", 3)),
            seq_no=int(data.get("seq_no", 0)),
            created_at=float(data.get("created_at", 0.0)),
            available_at=float(data.get("available_at", 0.0)),
            lease_expires_at=(
                float(data["lease_expires_at"])
                if data.get("lease_expires_at") is not None
                else None
            ),
            worker_id=str(data["worker_id"]) if data.get("worker_id") is not None else None,
            last_error=str(data["last_error"]) if data.get("last_error") is not None else None,
        )
