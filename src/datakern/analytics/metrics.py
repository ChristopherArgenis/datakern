"""Declarative, versioned metrics: one definition of every number (Layer 2).

Two teams that compute "revenue" differently produce two truths. A
:class:`MetricRegistry` makes that impossible: a metric is identified by
``name@version``, and registering the same identifier with a *different*
definition is an error (bump the version instead). Results carry the metric's
fingerprint and the snapshot ids they were computed from, so any number in a
report can be traced back to its exact definition and data.

Definitions are plain data (YAML/JSON), never code::

    metrics:
      - name: revenue
        version: 1.0.0
        dataset: orders
        measure: {sum: amount}             # or {"expr": <expression dict>}
        filter: [[status, "==", paid]]     # AND of [column, op, value] triples
        dimensions: [country, channel]     # the only allowed breakdowns
        unit: MXN
        description: Paid order value.
      - name: average_order_value
        version: 1.0.0
        ratio: {numerator: revenue@1.0.0, denominator: paid_orders@1.0.0}
        dimensions: [country]

Description, owner and tags are documentation: they do not change a metric's
fingerprint. Everything that changes a number does.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from datakern._canonical import fingerprint
from datakern._tabular import Records
from datakern.analytics.expr import AGGREGATIONS, Agg, Col, Expr, col, count_rows, expr_from_dict, lit
from datakern.analytics.lazy import LazyFrame
from datakern.core.exceptions import ExpressionError, MetricDefinitionError

if TYPE_CHECKING:
    from datakern.state.repository import Repository

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_SEMVER_RE = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
_FILTER_OPS = ("==", "!=", "<", "<=", ">", ">=", "in", "not_in", "is_null", "not_null")
_DOC_KEYS = ("description", "owner", "tags")
REGISTRY_DATASET = "metrics.registry"


def _version_key(version: str) -> tuple[int, int, int]:
    major, minor, patch = (int(p) for p in version.split("."))
    return (major, minor, patch)


def _check_identity(name: Any, version: Any) -> None:
    if not isinstance(name, str) or not _NAME_RE.match(name):
        raise MetricDefinitionError(f"invalid metric name {name!r}: use lower_snake_case (max 64 chars)")
    if not isinstance(version, str) or not _SEMVER_RE.match(version):
        raise MetricDefinitionError(f"metric {name}: version {version!r} must be MAJOR.MINOR.PATCH")


def parse_ref(ref: str) -> tuple[str, str | None]:
    """``"revenue@1.0.0"`` → ``("revenue", "1.0.0")``; ``"revenue"`` → ``("revenue", None)``."""
    name, _, version = ref.partition("@")
    return name, version or None


# --------------------------------------------------------------------------- #
# Declarative pieces
# --------------------------------------------------------------------------- #
def _measure_from(spec: Any, metric: str) -> Expr:
    if isinstance(spec, Expr):
        expr = spec
    elif isinstance(spec, Mapping) and set(spec) == {"expr"}:
        expr = expr_from_dict(spec["expr"])
    elif isinstance(spec, Mapping):
        aggs = [k for k in spec if k in AGGREGATIONS or k == "count_rows"]
        extra = set(spec) - set(aggs) - {"q"}
        if len(aggs) != 1 or extra:
            raise MetricDefinitionError(
                f"metric {metric}: measure must be {{<aggregation>: <column>}} "
                f"(one of {sorted(AGGREGATIONS | {'count_rows'})}) or {{'expr': ...}}, got {dict(spec)!r}"
            )
        fn = aggs[0]
        if fn in ("count_rows", "len"):
            expr = count_rows()
        else:
            column = spec[fn]
            if not isinstance(column, str):
                raise MetricDefinitionError(f"metric {metric}: {fn} needs a column name")
            if fn == "quantile":
                if "q" not in spec:
                    raise MetricDefinitionError(f"metric {metric}: quantile needs q")
                expr = col(column).quantile(float(spec["q"]))
            else:
                expr = Agg(fn, col(column))
    else:
        raise MetricDefinitionError(f"metric {metric}: invalid measure {spec!r}")
    if not expr.is_aggregate:
        raise MetricDefinitionError(f"metric {metric}: the measure must aggregate (e.g. sum, n_unique)")
    if _loose_columns(expr):
        raise MetricDefinitionError(
            f"metric {metric}: columns {sorted(_loose_columns(expr))} are used outside an aggregation"
        )
    return expr


def _loose_columns(expr: Expr) -> set[str]:
    if isinstance(expr, Agg):
        return set()
    if isinstance(expr, Col):
        return {expr.name}
    out: set[str] = set()
    for child in expr.children():
        out |= _loose_columns(child)
    return out


def _filter_from(spec: Any, metric: str) -> Expr | None:
    if spec is None:
        return None
    if isinstance(spec, Expr):
        return spec
    if isinstance(spec, Mapping) and set(spec) == {"expr"}:
        return expr_from_dict(spec["expr"])
    if not isinstance(spec, Sequence) or isinstance(spec, str):
        raise MetricDefinitionError(f"metric {metric}: filter must be a list of [column, op, value]")
    parts: list[Expr] = []
    for item in spec:
        if not isinstance(item, Sequence) or isinstance(item, str) or len(item) not in (2, 3):
            raise MetricDefinitionError(f"metric {metric}: bad filter condition {item!r}")
        column, op = item[0], item[1]
        value = item[2] if len(item) == 3 else None
        if not isinstance(column, str) or op not in _FILTER_OPS:
            raise MetricDefinitionError(f"metric {metric}: bad filter condition {item!r}; ops: {_FILTER_OPS}")
        c = col(column)
        if op == "is_null":
            parts.append(c.is_null())
        elif op == "not_null":
            parts.append(c.is_not_null())
        elif op in ("in", "not_in"):
            if not isinstance(value, Sequence) or isinstance(value, str):
                raise MetricDefinitionError(f"metric {metric}: {op} needs a list")
            cond = c.is_in(value)
            parts.append(cond if op == "in" else ~cond)
        else:
            parts.append(
                {
                    "==": c == value,
                    "!=": c != value,
                    "<": c < value,
                    "<=": c <= value,
                    ">": c > value,
                    ">=": c >= value,
                }[op]
            )
    if not parts:
        return None
    out = parts[0]
    for part in parts[1:]:
        out = out & part
    return out


def _docs(data: Mapping[str, Any]) -> dict[str, Any]:
    tags = data.get("tags", ())
    if isinstance(tags, str) or not all(isinstance(t, str) for t in tags):
        raise MetricDefinitionError("tags must be a list of strings")
    return {
        "description": data.get("description"),
        "owner": data.get("owner"),
        "tags": tuple(tags),
    }


# --------------------------------------------------------------------------- #
# Definitions
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, eq=False)
class Metric:
    """An aggregate over one dataset, optionally filtered, sliceable by declared dimensions."""

    name: str
    version: str
    dataset: str
    measure: Expr
    filter: Expr | None = None
    dimensions: tuple[str, ...] = ()
    unit: str | None = None
    description: str | None = None
    owner: str | None = None
    tags: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _check_identity(self.name, self.version)
        if not isinstance(self.dataset, str) or not self.dataset:
            raise MetricDefinitionError(f"metric {self.name}: dataset is required")
        object.__setattr__(self, "measure", _measure_from(self.measure, self.name))
        if self.filter is not None and self.filter.is_aggregate:
            raise MetricDefinitionError(f"metric {self.name}: the filter cannot aggregate")
        object.__setattr__(self, "dimensions", tuple(self.dimensions))
        if len(set(self.dimensions)) != len(self.dimensions):
            raise MetricDefinitionError(f"metric {self.name}: duplicate dimensions")
        if self.name in self.dimensions:
            raise MetricDefinitionError(f"metric {self.name}: a dimension cannot share the metric's name")

    @property
    def ref(self) -> str:
        return f"{self.name}@{self.version}"

    @property
    def required_columns(self) -> frozenset[str]:
        cols = set(self.measure.columns()) | set(self.dimensions)
        if self.filter is not None:
            cols |= self.filter.columns()
        return frozenset(cols)

    def definition(self) -> dict[str, Any]:
        """Everything that determines the numbers (the fingerprinted part)."""
        return {
            "kind": "metric",
            "name": self.name,
            "version": self.version,
            "dataset": self.dataset,
            "measure": {"expr": self.measure.to_dict()},
            "filter": None if self.filter is None else {"expr": self.filter.to_dict()},
            "dimensions": list(self.dimensions),
            "unit": self.unit,
        }

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.definition())

    def to_dict(self) -> dict[str, Any]:
        out = self.definition()
        del out["kind"]
        out.update({k: v for k, v in (("description", self.description), ("owner", self.owner)) if v})
        if self.tags:
            out["tags"] = list(self.tags)
        return {k: v for k, v in out.items() if v is not None}

    def query(self, source: LazyFrame, by: Sequence[str] = ()) -> LazyFrame:
        """The lazy query computing this metric over ``source``, broken down ``by``."""
        _check_by(self, by)
        missing = sorted(self.required_columns - set(source.columns))
        if missing:
            raise MetricDefinitionError(f"metric {self.ref}: source lacks column(s) {missing}")
        lf = source if self.filter is None else source.filter(self.filter)
        value = self.measure.alias(self.name)
        return lf.group_by(*by).agg(value) if by else lf.agg(value)


@dataclass(frozen=True, eq=False)
class RatioMetric:
    """``numerator / denominator`` of two registered metrics (null when the denominator is 0 or null)."""

    name: str
    version: str
    numerator: str
    denominator: str
    dimensions: tuple[str, ...] = ()
    unit: str | None = None
    description: str | None = None
    owner: str | None = None
    tags: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _check_identity(self.name, self.version)
        for ref in (self.numerator, self.denominator):
            name, version = parse_ref(ref)
            if version is None:
                raise MetricDefinitionError(
                    f"metric {self.name}: component {ref!r} must pin a version (name@MAJOR.MINOR.PATCH)"
                )
            _check_identity(name, version)
        object.__setattr__(self, "dimensions", tuple(self.dimensions))

    @property
    def ref(self) -> str:
        return f"{self.name}@{self.version}"

    def definition(self) -> dict[str, Any]:
        return {
            "kind": "ratio",
            "name": self.name,
            "version": self.version,
            "ratio": {"numerator": self.numerator, "denominator": self.denominator},
            "dimensions": list(self.dimensions),
            "unit": self.unit,
        }

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.definition())

    def to_dict(self) -> dict[str, Any]:
        out = self.definition()
        del out["kind"]
        out.update({k: v for k, v in (("description", self.description), ("owner", self.owner)) if v})
        if self.tags:
            out["tags"] = list(self.tags)
        return {k: v for k, v in out.items() if v is not None}


AnyMetric = Metric | RatioMetric
_METRIC_KEYS = {"name", "version", "dataset", "measure", "filter", "dimensions", "unit", *_DOC_KEYS}
_RATIO_KEYS = {"name", "version", "ratio", "dimensions", "unit", *_DOC_KEYS}


def metric_from_dict(data: Mapping[str, Any]) -> AnyMetric:
    """Parse one declarative definition (strict: unknown keys are errors)."""
    if not isinstance(data, Mapping):
        raise MetricDefinitionError(f"a metric definition must be an object, got {type(data).__name__}")
    name = data.get("name", "?")
    allowed = _RATIO_KEYS if "ratio" in data else _METRIC_KEYS
    unknown = set(data) - allowed
    if unknown:
        raise MetricDefinitionError(f"metric {name}: unknown key(s) {sorted(unknown)}")
    dims = data.get("dimensions", ())
    if isinstance(dims, str) or not all(isinstance(d, str) for d in dims):
        raise MetricDefinitionError(f"metric {name}: dimensions must be a list of column names")
    try:
        if "ratio" in data:
            ratio = data["ratio"]
            if not isinstance(ratio, Mapping) or set(ratio) != {"numerator", "denominator"}:
                raise MetricDefinitionError(f"metric {name}: ratio needs exactly numerator and denominator")
            return RatioMetric(
                name=data.get("name"),  # type: ignore[arg-type]
                version=data.get("version"),  # type: ignore[arg-type]
                numerator=ratio["numerator"],
                denominator=ratio["denominator"],
                dimensions=tuple(dims),
                unit=data.get("unit"),
                **_docs(data),
            )
        if "measure" not in data or "dataset" not in data:
            raise MetricDefinitionError(f"metric {name}: needs dataset and measure (or ratio)")
        return Metric(
            name=data.get("name"),  # type: ignore[arg-type]
            version=data.get("version"),  # type: ignore[arg-type]
            dataset=data["dataset"],
            measure=_measure_from(data["measure"], str(name)),
            filter=_filter_from(data.get("filter"), str(name)),
            dimensions=tuple(dims),
            unit=data.get("unit"),
            **_docs(data),
        )
    except ExpressionError as exc:
        raise MetricDefinitionError(f"metric {name}: {exc}") from exc


def _check_by(metric: AnyMetric, by: Sequence[str]) -> None:
    undeclared = [d for d in by if d not in metric.dimensions]
    if undeclared:
        raise MetricDefinitionError(
            f"metric {metric.ref} cannot be broken down by {undeclared}: declared dimensions are "
            f"{list(metric.dimensions)} (add them in a new version)"
        )
    if len(set(by)) != len(by):
        raise MetricDefinitionError(f"duplicate dimensions in {list(by)}")


# --------------------------------------------------------------------------- #
# Results
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class MetricResult:
    """Values of a metric plus everything needed to reproduce them."""

    metric: str
    version: str
    fingerprint: str
    by: tuple[str, ...]
    rows: Records
    sources: tuple[Mapping[str, Any], ...] = field(default=())

    @property
    def value(self) -> Any:
        """The single value of an undimensioned metric."""
        if self.by:
            raise MetricDefinitionError(f"{self.metric} is broken down by {list(self.by)}: read .rows")
        return self.rows[0][self.metric] if self.rows else None

    def lineage(self) -> dict[str, Any]:
        return {
            "metric": f"{self.metric}@{self.version}",
            "metric_fingerprint": self.fingerprint,
            "by": list(self.by),
            "sources": [dict(s) for s in self.sources],
        }


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


class MetricRegistry:
    """The catalogue of metric definitions; refuses conflicting redefinitions."""

    def __init__(self, metrics: Iterable[AnyMetric] = ()) -> None:
        self._metrics: dict[tuple[str, str], AnyMetric] = {}
        for metric in metrics:
            self.register(metric)

    # -- catalogue --------------------------------------------------------------
    def register(self, metric: AnyMetric) -> AnyMetric:
        key = (metric.name, metric.version)
        existing = self._metrics.get(key)
        if existing is not None:
            if existing.fingerprint != metric.fingerprint:
                raise MetricDefinitionError(
                    f"{metric.ref} is already defined differently "
                    f"({existing.fingerprint[:12]} vs {metric.fingerprint[:12]}): publish a new version"
                )
            return existing
        if isinstance(metric, RatioMetric):
            for ref in (metric.numerator, metric.denominator):
                component = self.get(ref)
                if isinstance(component, RatioMetric):
                    raise MetricDefinitionError(f"{metric.ref}: ratio of ratios is not supported ({ref})")
                _check_by(component, metric.dimensions)
        self._metrics[key] = metric
        return metric

    def define(self, **definition: Any) -> AnyMetric:
        """Declare and register a metric from keyword arguments (same keys as the YAML form)."""
        return self.register(metric_from_dict(definition))

    def get(self, name: str, version: str | None = None) -> AnyMetric:
        if version is None:
            name, version = parse_ref(name)
        if version is None:
            versions = self.versions(name)
            if not versions:
                raise MetricDefinitionError(f"unknown metric {name!r}")
            version = versions[-1]
        try:
            return self._metrics[(name, version)]
        except KeyError:
            raise MetricDefinitionError(f"unknown metric {name}@{version}") from None

    def versions(self, name: str) -> list[str]:
        return sorted((v for n, v in self._metrics if n == name), key=_version_key)

    def names(self) -> list[str]:
        return sorted({n for n, _ in self._metrics})

    def __iter__(self) -> Any:
        return iter(sorted(self._metrics.values(), key=lambda m: (m.name, _version_key(m.version))))

    def __len__(self) -> int:
        return len(self._metrics)

    def __contains__(self, ref: object) -> bool:
        if not isinstance(ref, str):
            return False
        try:
            self.get(ref)
        except MetricDefinitionError:
            return False
        return True

    # -- computation -----------------------------------------------------------
    def compute(
        self,
        name: str,
        source: Any,
        *,
        by: Sequence[str] = (),
        version: str | None = None,
        rev: str = "HEAD",
    ) -> MetricResult:
        """Compute a metric.

        ``source`` is a :class:`~datakern.state.repository.Repository` (the
        metric's dataset is scanned at ``rev``), a :class:`LazyFrame` or rows.
        """
        metric = self.get(name, version)
        by = tuple(by)
        if isinstance(metric, RatioMetric):
            return self._ratio(metric, source, by, rev)
        frame = self._frame(metric, source, rev)
        rows = metric.query(frame, by).collect()
        return MetricResult(metric.name, metric.version, metric.fingerprint, by, rows, tuple(frame.sources()))

    def _frame(self, metric: Metric, source: Any, rev: str) -> LazyFrame:
        if isinstance(source, LazyFrame):
            return source
        if hasattr(source, "snapshot") and hasattr(source, "read_snapshot"):
            return LazyFrame.scan(source, metric.dataset, rev)
        return LazyFrame.from_records(source)

    def _ratio(self, metric: RatioMetric, source: Any, by: tuple[str, ...], rev: str) -> MetricResult:
        _check_by(metric, by)
        num = self.compute(metric.numerator, source, by=by, rev=rev)
        den = self.compute(metric.denominator, source, by=by, rev=rev)
        n_frame = LazyFrame.from_records(num.rows).rename({num.metric: "_numerator"})
        d_frame = LazyFrame.from_records(den.rows).rename({den.metric: "_denominator"})
        if by:
            joined = n_frame.join(d_frame, list(by), how="left")
        else:
            denominator = lit(den.rows[0][den.metric] if den.rows else None)
            joined = n_frame.with_columns(denominator.alias("_denominator"))
        value = (col("_numerator") / col("_denominator")).alias(metric.name)
        rows = joined.select(*by, value).collect()
        sources = {json.dumps(dict(s), sort_keys=True): s for s in (*num.sources, *den.sources)}
        return MetricResult(
            metric.name,
            metric.version,
            metric.fingerprint,
            by,
            rows,
            tuple(sources[k] for k in sorted(sources)),
        )

    # -- persistence -----------------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        return {"metrics": [m.to_dict() for m in self]}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> MetricRegistry:
        if not isinstance(data, Mapping) or set(data) != {"metrics"}:
            raise MetricDefinitionError("a metrics document is {'metrics': [ ... ]}")
        registry = cls()
        pending = [metric_from_dict(d) for d in data["metrics"]]
        # Plain metrics first: ratios are validated against their components.
        for metric in sorted(pending, key=lambda m: isinstance(m, RatioMetric)):
            registry.register(metric)
        return registry

    @classmethod
    def load(cls, *paths: str | Path) -> MetricRegistry:
        """Load YAML or JSON metric documents (``yaml.safe_load``; no code execution)."""
        merged: list[Any] = []
        for path in paths:
            p = Path(path)
            text = p.read_text(encoding="utf-8")
            if p.suffix in (".yaml", ".yml"):
                import yaml

                data = yaml.safe_load(text)
            else:
                data = json.loads(text)
            if not isinstance(data, Mapping) or set(data) != {"metrics"}:
                raise MetricDefinitionError(f"{p}: a metrics document is {{'metrics': [ ... ]}}")
            merged.extend(data["metrics"])
        return cls.from_dict({"metrics": merged})

    def to_records(self) -> Records:
        """One row per definition, for storage as a dataset (see :data:`REGISTRY_DATASET`)."""
        return [
            {
                "name": m.name,
                "version": m.version,
                "fingerprint": m.fingerprint,
                "definition": json.dumps(m.to_dict(), sort_keys=True, separators=(",", ":")),
            }
            for m in self
        ]

    @classmethod
    def from_records(cls, rows: Iterable[Mapping[str, Any]]) -> MetricRegistry:
        defs = []
        for row in rows:
            definition = json.loads(row["definition"])
            metric = metric_from_dict(definition)
            if metric.fingerprint != row.get("fingerprint"):
                raise MetricDefinitionError(f"{metric.ref}: stored fingerprint does not match its definition")
            defs.append(definition)
        return cls.from_dict({"metrics": defs})

    @classmethod
    def from_repo(cls, repo: Repository, rev: str = "HEAD") -> MetricRegistry:
        if REGISTRY_DATASET not in repo.datasets(rev):
            return cls()
        return cls.from_records(repo.read(REGISTRY_DATASET, rev))


__all__ = [
    "REGISTRY_DATASET",
    "Metric",
    "MetricRegistry",
    "MetricResult",
    "RatioMetric",
    "metric_from_dict",
    "parse_ref",
]
