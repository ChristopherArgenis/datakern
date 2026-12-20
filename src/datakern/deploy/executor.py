"""Hybrid executor: place every pipeline node on local, container or serverless compute.

Placement rules, in order:

1. ``resources["target"]`` = ``"local"`` | ``"container"`` | ``"serverless"`` forces a target.
2. Any :class:`~datakern.deploy.hybrid_router.ResourceProfile` key in
   ``resources`` (``gpu``, ``memory_mb``, ``stateful``, ...) routes the node
   through the decision matrix (:func:`~datakern.deploy.hybrid_router.route`).
3. Otherwise the node runs locally, in the executor's thread pool.

A node routed to a target that is not configured fails loudly instead of
silently running somewhere else (a GPU job must not fall back to a laptop).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Protocol

from datakern.core.dag import Node
from datakern.core.exceptions import ComputeError
from datakern.deploy.container import TaskOutcome
from datakern.deploy.hybrid_router import ComputeKind, ResourceProfile, route

LOCAL = "local"


class ComputeTarget(Protocol):
    kind: str

    def run(self, fn: Callable[..., Any], kwargs: Mapping[str, Any], codec: str = "json") -> TaskOutcome: ...


class HybridExecutor:
    def __init__(
        self,
        *,
        container: ComputeTarget | None = None,
        serverless: ComputeTarget | None = None,
        max_workers: int = 8,
        router: Callable[[ResourceProfile], Any] = route,
    ) -> None:
        self.targets: dict[str, ComputeTarget] = {}
        if container is not None:
            self.targets[ComputeKind.CONTAINER.value] = container
        if serverless is not None:
            self.targets[ComputeKind.SERVERLESS.value] = serverless
        self.router = router
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="datakern-hybrid")

    def place(self, node: Node) -> tuple[str, tuple[str, ...]]:
        """Return ``(target_name, reasons)`` for ``node`` without running it."""
        forced = node.resources.get("target")
        if forced is not None:
            if forced not in (LOCAL, ComputeKind.CONTAINER.value, ComputeKind.SERVERLESS.value):
                raise ComputeError(f"node {node.name!r}: unknown target {forced!r}")
            return str(forced), ("explicit target",)
        profile = ResourceProfile.from_resources(node.resources)
        if profile is None:
            return LOCAL, ("no resource profile declared",)
        decision = self.router(profile)
        return decision.kind.value, tuple(decision.reasons)

    def submit_node(self, node: Node, kwargs: Mapping[str, Any]) -> Future[TaskOutcome]:
        target_name, reasons = self.place(node)
        if target_name == LOCAL:
            return self._pool.submit(self._run_local, node, dict(kwargs), reasons)
        target = self.targets.get(target_name)
        if target is None:
            future: Future[TaskOutcome] = Future()
            future.set_exception(
                ComputeError(f"node {node.name!r} needs a {target_name} target, but none is configured")
            )
            return future
        return self._pool.submit(self._run_remote, target, node, dict(kwargs), reasons)

    @staticmethod
    def _run_local(node: Node, kwargs: dict[str, Any], reasons: tuple[str, ...]) -> TaskOutcome:
        started = time.perf_counter()
        value = node.fn(**kwargs)
        return TaskOutcome(value, time.perf_counter() - started, {"target": LOCAL, "reasons": list(reasons)})

    @staticmethod
    def _run_remote(
        target: ComputeTarget, node: Node, kwargs: dict[str, Any], reasons: tuple[str, ...]
    ) -> TaskOutcome:
        outcome = target.run(node.fn, kwargs, node.codec)
        outcome.placement = {**outcome.placement, "reasons": list(reasons)}
        return outcome

    # Executor protocol (used for plain callables) ----------------------- #
    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Future[Any]:
        return self._pool.submit(fn, **kwargs)

    def shutdown(self) -> None:
        self._pool.shutdown(wait=True)
