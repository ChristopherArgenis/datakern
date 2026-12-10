"""Serverless (FaaS) compute target — implemented in Bloque 3."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any


class ServerlessTarget:
    kind = "serverless"

    def __init__(self, function_name: str, *, memory_mb: int = 512, timeout_s: float = 60.0) -> None:
        self.function_name = function_name
        self.memory_mb = memory_mb
        self.timeout_s = timeout_s

    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Any:  # pragma: no cover
        raise NotImplementedError("serverless execution lands in Bloque 3 (2-24 Jan)")
