"""Bounded ring buffer decoupling producers (inference loops) from consumers.

Writes never block and never fail: when full, the oldest item is overwritten.
Every item gets a monotonically increasing sequence number so slow readers can
detect how many items they missed.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Generic, TypeVar

T = TypeVar("T")


class RingBuffer(Generic[T]):
    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._items: list[tuple[int, T] | None] = [None] * capacity
        self._next_seq = 0
        self._lock = threading.Lock()

    def push(self, item: T) -> int:
        """Append ``item`` and return its sequence number (O(1), non-blocking)."""
        with self._lock:
            seq = self._next_seq
            self._items[seq % self.capacity] = (seq, item)
            self._next_seq = seq + 1
            return seq

    def push_with(self, make: Callable[[int], T]) -> int:
        """Build the item from its sequence number atomically, then append it."""
        with self._lock:
            seq = self._next_seq
            self._items[seq % self.capacity] = (seq, make(seq))
            self._next_seq = seq + 1
            return seq

    @property
    def next_seq(self) -> int:
        return self._next_seq

    def __len__(self) -> int:
        return min(self._next_seq, self.capacity)

    def read_since(self, seq: int) -> tuple[list[T], int, int]:
        """Items with sequence ``>= seq``.

        Returns ``(items, next_seq, dropped)`` where ``dropped`` counts items
        the reader lost because they were overwritten.
        """
        with self._lock:
            end = self._next_seq
            oldest = max(0, end - self.capacity)
            start = max(seq, oldest)
            dropped = max(0, oldest - seq)
            items = []
            for s in range(start, end):
                entry = self._items[s % self.capacity]
                assert entry is not None and entry[0] == s
                items.append(entry[1])
            return items, end, dropped

    def latest(self, n: int = 1) -> list[T]:
        items, _, _ = self.read_since(max(0, self._next_seq - n))
        return items
