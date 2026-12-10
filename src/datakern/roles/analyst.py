"""Data Analyst workspace: schema exploration, profiling and derived views (Layer 2).

Bloque 1 ships eager, pure-Python views. Lazy evaluation and versioned metric
definitions arrive with the Layer 2 transformation library.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from datakern._tabular import Records
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace
from datakern.state.commit import Commit

Aggregation = tuple[str, str]  # (source column, function)

_AGGREGATIONS: dict[str, Callable[[list[Any]], Any]] = {
    "count": len,
    "sum": lambda xs: math.fsum(xs) if any(isinstance(x, float) for x in xs) else sum(xs),
    "mean": lambda xs: math.fsum(xs) / len(xs) if xs else None,
    "min": lambda xs: min(xs) if xs else None,
    "max": lambda xs: max(xs) if xs else None,
    "distinct": lambda xs: len({repr(x) for x in xs}),
}


def derive(
    records: Records,
    *,
    where: Callable[[Mapping[str, Any]], bool] | None = None,
    select: Iterable[str] | None = None,
    group_by: Iterable[str] | None = None,
    aggregations: Mapping[str, Aggregation] | None = None,
) -> Records:
    """Pure function: filter → (group + aggregate | project). Nulls are skipped in aggregates."""
    rows = [r for r in records if where is None or where(r)]
    if aggregations:
        keys = list(group_by or [])
        for out, (_, fn) in aggregations.items():
            if fn not in _AGGREGATIONS:
                raise ValueError(f"unknown aggregation {fn!r} for {out!r}; use {sorted(_AGGREGATIONS)}")
        groups: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
        for row in rows:
            groups.setdefault(tuple(row.get(k) for k in keys), []).append(row)
        result = []
        for key, members in groups.items():
            out_row = dict(zip(keys, key, strict=True))
            for out, (column, fn) in aggregations.items():
                values = [m.get(column) for m in members if m.get(column) is not None]
                out_row[out] = _AGGREGATIONS[fn](values)
            result.append(out_row)
        return result
    if group_by:
        raise ValueError("group_by requires aggregations")
    if select is not None:
        columns = list(select)
        return [{c: row.get(c) for c in columns} for row in rows]
    return [dict(r) for r in rows]


class DataAnalystWorkspace(RoleWorkspace):
    def profile(self, name: str, rev: str = "HEAD") -> dict[str, Any]:
        """Row count, schema and per-column statistics, without reading the data."""
        self._require(Permission.SCHEMA_READ)
        snap = self.repo.snapshot(name, rev)
        return {
            "name": snap.name,
            "row_count": snap.row_count,
            "schema": snap.schema.to_dict(),
            "stats": {k: dict(v) for k, v in snap.stats.items()},
            "contract": dict(snap.contract) if snap.contract else None,
        }

    def derive_view(
        self,
        source: str,
        *,
        rev: str = "HEAD",
        where: Callable[[Mapping[str, Any]], bool] | None = None,
        select: Iterable[str] | None = None,
        group_by: Iterable[str] | None = None,
        aggregations: Mapping[str, Aggregation] | None = None,
    ) -> Records:
        self._require(Permission.DATA_READ, Permission.VIEW_DERIVE)
        return derive(
            self.repo.read(source, rev),
            where=where,
            select=select,
            group_by=group_by,
            aggregations=aggregations,
        )

    def publish_view(self, name: str, rows: Records, *, source: str, message: str | None = None) -> Commit:
        """Commit a derived view, recording its source in the commit metadata."""
        self._require(Permission.VIEW_DERIVE)
        return self._commit(
            message or f"view {name} derived from {source}",
            data={name: rows},
            include_staged=False,
            deploy_permission=Permission.DEPLOY_REPORTING,
            metadata={"derived_from": source},
        )
