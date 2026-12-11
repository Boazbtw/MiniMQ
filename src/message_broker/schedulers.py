"""Polymorphic scheduling strategies (FIFO deque vs. Priority min-heap)."""

import heapq
from abc import ABC, abstractmethod
from collections import deque

from message_broker.models import Message


class Scheduler(ABC):
    """Abstract base class defining queue scheduling polymorphism."""

    @abstractmethod
    def enqueue(self, message: Message) -> None:
        """Insert a message into the ready queue."""

    @abstractmethod
    def dequeue(self) -> Message | None:
        """Pop and return the next message according to policy, or None if empty."""

    @abstractmethod
    def snapshot(self) -> list[Message]:
        """Return a non-destructive ordered view of queued messages."""

    @abstractmethod
    def clear(self) -> None:
        """Remove all queued messages."""

    @abstractmethod
    def __len__(self) -> int:
        """Return number of messages currently waiting in the scheduler."""


class FIFOScheduler(Scheduler):
    """First-In, First-Out queue backed by ``collections.deque`` (O(1) push/pop)."""

    def __init__(self) -> None:
        self._queue: deque[Message] = deque()

    def enqueue(self, message: Message) -> None:
        self._queue.append(message)

    def dequeue(self) -> Message | None:
        if not self._queue:
            return None
        return self._queue.popleft()

    def snapshot(self) -> list[Message]:
        return list(self._queue)

    def clear(self) -> None:
        self._queue.clear()

    def __len__(self) -> int:
        return len(self._queue)


class PriorityScheduler(Scheduler):
    """Urgent-first min-heap scheduler backed by ``heapq`` (O(log n) push/pop).

    Orders by ``(priority, seq_no)`` so urgent tasks preempt normal ones while
    preserving strict FIFO arrival order among equal-priority messages.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[int, int, str, Message]] = []

    def enqueue(self, message: Message) -> None:
        heapq.heappush(
            self._heap,
            (int(message.priority), message.seq_no, message.id, message),
        )

    def dequeue(self) -> Message | None:
        if not self._heap:
            return None
        _prio, _seq, _mid, message = heapq.heappop(self._heap)
        return message

    def snapshot(self) -> list[Message]:
        return [item[3] for item in sorted(self._heap, key=lambda entry: (entry[0], entry[1]))]

    def clear(self) -> None:
        self._heap.clear()

    def __len__(self) -> int:
        return len(self._heap)


def build_scheduler(strategy: str) -> Scheduler:
    """Factory returning a Scheduler implementation by name ('fifo' or 'priority')."""
    normalized = strategy.strip().lower()
    if normalized == "fifo":
        return FIFOScheduler()
    if normalized == "priority":
        return PriorityScheduler()
    raise ValueError(f"Unsupported scheduler strategy: {strategy!r}")
