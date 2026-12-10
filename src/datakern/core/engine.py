"""Deterministic DAG execution engine.

Bloque 1 scope: resolve the topological plan and run it on a local executor.
Checkpoints, selective resumption and remote delegation are Bloque 2/3 work
and will extend :class:`Engine` without changing :meth:`Engine.run`.
"""

from __future__ import annotations

import secrets
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from datakern.core.dag import DAG
from datakern.core.exceptions import NodeExecutionError
from datakern.core.scheduler import Executor, LocalExecutor, plan


def _new_execution_id() -> str:
    token = secrets.token_hex(6)
    return f"run_{token[:8]}_{token[8:]}"


@dataclass
class RunResult:
    execution_id: str
    dag_name: str
    outputs: dict[str, Any] = field(default_factory=dict)
    durations: dict[str, float] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)

    def __getitem__(self, node: str) -> Any:
        return self.outputs[node]


class Engine:
    def __init__(self, executor: Executor | None = None) -> None:
        self.executor = executor or LocalExecutor()

    def run(
        self,
        dag: DAG,
        *,
        targets: Iterable[str] | None = None,
        inputs: Mapping[str, Any] | None = None,
        execution_id: str | None = None,
    ) -> RunResult:
        """Execute ``dag`` (or only what ``targets`` need).

        ``inputs`` pre-seeds node outputs: a node whose name is in ``inputs``
        is not executed and its value is passed downstream as-is.
        """
        graph = dag.subgraph(targets) if targets is not None else dag
        execution_plan = plan(graph)
        result = RunResult(execution_id or _new_execution_id(), dag.name)
        result.outputs.update(inputs or {})
        for stage in execution_plan.stages:
            pending = []
            for name in stage:
                if name in result.outputs:
                    continue
                node = graph[name]
                kwargs = {dep: result.outputs[dep] for dep in node.depends_on}
                pending.append((name, time.perf_counter(), self.executor.submit(node.fn, kwargs)))
            for name, started, future in pending:
                try:
                    result.outputs[name] = future.result()
                except Exception as exc:
                    raise NodeExecutionError(name, exc) from exc
                result.durations[name] = time.perf_counter() - started
                result.order.append(name)
        return result
