"""Data Analyst workspace: exploration, lazy queries, versioned metrics and views (Layer 2).

:meth:`DataAnalystWorkspace.derive_view` is the simple eager helper;
:meth:`~DataAnalystWorkspace.lazy` gives the full lazy query engine
(:mod:`datakern.analytics`), and metrics come from the repository's
versioned registry (:mod:`datakern.analytics.metrics`).
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from datakern._tabular import Records
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace
from datakern.state.commit import Commit

if TYPE_CHECKING:
    from datakern.analytics.lazy import LazyFrame
    from datakern.analytics.metrics import MetricRegistry, MetricResult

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

    # -- Layer 2: lazy queries and metrics ------------------------------------------
    def lazy(self, name: str, rev: str = "HEAD") -> LazyFrame:
        """A lazy query over dataset ``name``, pinned to its snapshot at ``rev``."""
        from datakern.analytics.lazy import LazyFrame

        self._require(Permission.DATA_READ)
        return LazyFrame.scan(self.repo, name, rev)

    def metrics(self, rev: str = "HEAD") -> MetricRegistry:
        """The metric registry stored in the repository at ``rev``."""
        from datakern.analytics.metrics import MetricRegistry

        self._require(Permission.DATA_READ)
        return MetricRegistry.from_repo(self.repo, rev)

    def define_metrics(
        self, definitions: MetricRegistry | str | Path, *, message: str | None = None
    ) -> Commit:
        """Merge metric definitions into the repository's registry and commit it.

        Fails (nothing committed) if any ``name@version`` already exists with a
        different definition.
        """
        from datakern.analytics.metrics import REGISTRY_DATASET, MetricRegistry

        self._require(Permission.METRIC_DEFINE, Permission.STATE_COMMIT, action="define_metrics")
        incoming = (
            definitions if isinstance(definitions, MetricRegistry) else MetricRegistry.load(definitions)
        )
        merged = MetricRegistry.from_repo(self.repo)
        added = [m.ref for m in incoming if m.ref not in merged]
        for metric in sorted(incoming, key=lambda m: type(m).__name__ == "RatioMetric"):
            merged.register(metric)
        return self._commit(
            message or f"define metrics: {', '.join(added) or 'no new definitions'}",
            data={REGISTRY_DATASET: merged.to_records()},
            include_staged=False,
            deploy_permission=Permission.DEPLOY_REPORTING,
            metadata={"metrics_added": added},
        )

    def compute_metric(
        self, name: str, *, by: Iterable[str] = (), rev: str = "HEAD", version: str | None = None
    ) -> MetricResult:
        """Compute a registered metric from the definitions and data at ``rev``."""
        self._require(Permission.DATA_READ, action="compute_metric", target=name)
        return self.metrics(rev).compute(name, self.repo, by=tuple(by), version=version, rev=rev)

    def publish_metric(
        self, result: MetricResult, *, name: str | None = None, message: str | None = None
    ) -> Commit:
        """Commit a metric result as a dataset, with its full lineage in the commit metadata."""
        self._require(Permission.VIEW_DERIVE)
        dataset = name or f"metric.{result.metric}"
        return self._commit(
            message or f"metric {result.metric}@{result.version} by {list(result.by)}",
            data={dataset: result.rows},
            include_staged=False,
            deploy_permission=Permission.DEPLOY_REPORTING,
            metadata=result.lineage(),
        )
