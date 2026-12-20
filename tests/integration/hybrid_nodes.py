"""Module-level functions used by the hybrid deployment tests.

Remote targets run functions by reference (``module:qualname``), so they must
live in an importable module rather than inside test functions.
"""

from __future__ import annotations

import os
import socket
import time


def add(a: int, b: int) -> int:
    return a + b


def stats(values: list[float]) -> dict[str, float]:
    return {"n": len(values), "mean": sum(values) / len(values), "max": max(values)}


def whoami() -> dict[str, object]:
    return {"pid": os.getpid(), "uid": os.getuid() if hasattr(os, "getuid") else None}


def boom(message: str) -> None:
    raise ValueError(message)


def sleepy(seconds: float) -> str:
    time.sleep(seconds)
    return "woke"


def try_network() -> str:
    try:
        socket.create_connection(("1.1.1.1", 53), timeout=2).close()
    except OSError as exc:
        return f"blocked: {type(exc).__name__}"
    return "connected"


def try_write_root() -> str:
    try:
        with open("/datakern-escape", "w") as fh:
            fh.write("x")
    except OSError as exc:
        return f"blocked: {type(exc).__name__}"
    return "written"


def _private() -> str:  # never callable remotely
    return "secret"
