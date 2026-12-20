"""Execution planning and executors.

Local executors live here; process / container / serverless placement is
provided by :class:`datakern.deploy.HybridExecutor` through the same protocol.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Protocol

from datakern.core.dag import DAG


@dataclass(frozen=True)
class ExecutionPlan:
    dag_name: str
    stages: tuple[tuple[str, ...], ...]

    @property
    def order(self) -> list[str]:
        return [name for stage in self.stages for name in stage]


def plan(dag: DAG) -> ExecutionPlan:
    return ExecutionPlan(dag.name, tuple(tuple(stage) for stage in dag.levels()))


class Executor(Protocol):
    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Future[Any]: ...

    def shutdown(self) -> None: ...


class LocalExecutor:
    """Runs nodes synchronously in the calling thread."""

    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Future[Any]:
        future: Future[Any] = Future()
        try:
            future.set_result(fn(**kwargs))
        except BaseException as exc:
            future.set_exception(exc)
        return future

    def shutdown(self) -> None:
        pass


class ThreadExecutor:
    """Runs independent nodes of a stage concurrently on a thread pool."""

    def __init__(self, max_workers: int | None = None) -> None:
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="datakern")

    def submit(self, fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> Future[Any]:
        return self._pool.submit(fn, **kwargs)

    def shutdown(self) -> None:
        self._pool.shutdown(wait=True)
