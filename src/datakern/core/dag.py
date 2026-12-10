"""Directed acyclic graphs of pipeline nodes.

A node is a callable whose keyword arguments are the outputs of the nodes it
depends on::

    dag = DAG("features")

    @dag.node()
    def raw(): ...

    @dag.node(depends_on=["raw"])
    def clean(raw): ...
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from graphlib import CycleError as _GraphlibCycleError
from graphlib import TopologicalSorter
from typing import Any

from datakern.core.exceptions import CycleError, DAGError

_NODE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class Node:
    name: str
    fn: Callable[..., Any]
    depends_on: tuple[str, ...] = ()
    resources: Mapping[str, Any] = field(default_factory=dict)
    description: str | None = None


class DAG:
    def __init__(self, name: str = "pipeline") -> None:
        self.name = name
        self._nodes: dict[str, Node] = {}

    # ------------------------------------------------------------------ #
    def add(
        self,
        name: str,
        fn: Callable[..., Any],
        *,
        depends_on: Iterable[str] = (),
        resources: Mapping[str, Any] | None = None,
        description: str | None = None,
    ) -> Node:
        if not isinstance(name, str) or not _NODE_NAME_RE.match(name):
            raise DAGError(f"invalid node name {name!r}: it must be a Python identifier")
        if name in self._nodes:
            raise DAGError(f"node {name!r} already exists")
        if not callable(fn):
            raise DAGError(f"node {name!r}: fn is not callable")
        deps = tuple(dict.fromkeys(depends_on))
        if name in deps:
            raise CycleError(f"node {name!r} depends on itself")
        node = Node(name, fn, deps, dict(resources or {}), description or fn.__doc__)
        self._nodes[name] = node
        return node

    def node(
        self,
        name: str | None = None,
        *,
        depends_on: Iterable[str] = (),
        resources: Mapping[str, Any] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator form of :meth:`add`."""

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            self.add(name or fn.__name__, fn, depends_on=depends_on, resources=resources)
            return fn

        return decorator

    # ------------------------------------------------------------------ #
    @property
    def nodes(self) -> dict[str, Node]:
        return dict(self._nodes)

    def __contains__(self, name: object) -> bool:
        return name in self._nodes

    def __len__(self) -> int:
        return len(self._nodes)

    def __getitem__(self, name: str) -> Node:
        return self._nodes[name]

    def validate(self) -> None:
        """Raise if a dependency is undefined or the graph has a cycle."""
        for node in self._nodes.values():
            missing = [d for d in node.depends_on if d not in self._nodes]
            if missing:
                raise DAGError(f"node {node.name!r} depends on undefined node(s) {missing}")
        self.topological_order()

    def _sorter(self) -> TopologicalSorter[str]:
        return TopologicalSorter({n.name: n.depends_on for n in self._nodes.values()})

    def topological_order(self) -> list[str]:
        try:
            return list(self._sorter().static_order())
        except _GraphlibCycleError as exc:
            cycle = " -> ".join(exc.args[1]) if len(exc.args) > 1 else "?"
            raise CycleError(f"cycle detected: {cycle}") from None

    def levels(self) -> list[list[str]]:
        """Groups of nodes that can run in parallel, in execution order."""
        self.validate()
        sorter = self._sorter()
        sorter.prepare()
        stages = []
        while sorter.is_active():
            ready = sorted(sorter.get_ready())
            stages.append(ready)
            sorter.done(*ready)
        return stages

    def upstream(self, name: str) -> set[str]:
        """All transitive dependencies of ``name``."""
        seen: set[str] = set()
        stack = list(self._nodes[name].depends_on)
        while stack:
            current = stack.pop()
            if current not in seen:
                seen.add(current)
                stack.extend(self._nodes[current].depends_on)
        return seen

    def downstream(self, name: str) -> set[str]:
        """All nodes that transitively depend on ``name``."""
        if name not in self._nodes:
            raise KeyError(name)
        return {n for n in self._nodes if name in self.upstream(n)}

    def subgraph(self, targets: Iterable[str]) -> DAG:
        """The minimal DAG needed to compute ``targets``."""
        keep: set[str] = set()
        for target in targets:
            keep |= {target, *self.upstream(target)}
        sub = DAG(f"{self.name}[sub]")
        for name in self.topological_order():
            if name in keep:
                node = self._nodes[name]
                sub.add(name, node.fn, depends_on=node.depends_on, resources=node.resources)
        return sub

    def __repr__(self) -> str:
        return f"DAG({self.name!r}, nodes={len(self)})"
