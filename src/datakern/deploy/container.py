"""Container (OCI / Kubernetes) compute target — implemented in Bloque 3."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any


class ContainerTarget:
    kind = "container"

    def __init__(self, image: str, *, gpus: int = 0, namespace: str = "default") -> None:
        self.image = image
        self.gpus = gpus
        self.namespace = namespace

    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Any:  # pragma: no cover
        raise NotImplementedError("container execution lands in Bloque 3 (2-24 Jan)")
