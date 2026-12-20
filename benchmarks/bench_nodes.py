"""Workload functions for the benchmarks (module level: remote targets import them by reference)."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any


def add(a: int, b: int) -> int:
    return a + b


def busy(ms: float) -> None:
    """Simulate ``ms`` milliseconds of work (sleep: deterministic and GIL-free, like I/O or native code)."""
    time.sleep(ms / 1000)


def make_work(ms: float, seed: int) -> Callable[[], int]:
    def extract() -> int:
        busy(ms)
        return seed

    extract.__name__ = f"extract_{seed}"
    return extract


def make_step(ms: float) -> Callable[..., Any]:
    def transform(**inputs: Any) -> int:
        busy(ms)
        return sum(inputs.values()) + 1

    return transform
