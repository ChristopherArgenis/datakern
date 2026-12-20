"""Lazy, optimizable transformations over tabular data (Layer 2).

A :class:`LazyFrame` is a logical plan: building it reads nothing. Column
names are checked while the plan is built (a typo fails immediately, not after
an hour of computation), and :meth:`LazyFrame.collect` optimizes the plan and
streams rows through it::

    import datakern as dk
    from datakern.analytics import col, scan

    top = (
        scan(repo, "orders")                       # pinned to the snapshot at HEAD
        .filter(col("country") == "MX")
        .with_columns((col("price") * col("qty")).alias("revenue"))
        .group_by("customer_id")
        .agg(col("revenue").sum().alias("revenue"))
        .sort("revenue", descending=True)
        .limit(10)
    )
    print(top.explain())                           # optimized plan
    rows = top.collect()

Optimizations (none of them changes a result or introduces an error):

* **predicate pushdown**: filters move below projections, derived columns,
  sorts, renames, group-by keys, distinct and the left side of joins. Only a
  *prefix* of a conjunction moves, so guards such as
  ``(col("kind") == "num") & (col("v").cast("int64") > 3)`` keep their order;
* **projection pushdown**: scans keep only the columns the query needs and
  unused derived columns are never computed;
* **top-k**: ``sort(...).limit(k)`` keeps ``k`` rows in a heap instead of
  sorting everything; ``limit`` stops reading its input early.

A plan scanned from a repository is pinned to an immutable snapshot id, so
:attr:`LazyFrame.fingerprint` identifies the result exactly: same fingerprint,
same rows.
"""

from __future__ import annotations

import functools
import heapq
import itertools
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, cast

from datakern._canonical import canonical_json, fingerprint
from datakern._tabular import Records, column_names, to_records
from datakern.analytics.expr import (
    Agg,
    Alias,
    BinOp,
    Col,
    Expr,
    GroupRow,
    as_named,
    wrap,
)
from datakern.core.exceptions import ExpressionError

if TYPE_CHECKING:
    from datakern.analytics.matrix import Matrix
    from datakern.state.repository import Repository

Record = dict[str, Any]
Named = tuple[tuple[str, Expr], ...]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _check_columns(needed: Iterable[str], available: Sequence[str], where: str) -> None:
    missing = sorted(set(needed) - set(available))
    if missing:
        raise ExpressionError(f"{where}: unknown column(s) {missing}; available: {list(available)}")


def _no_aggregates(exprs: Iterable[Expr], where: str) -> None:
    for expr in exprs:
        if expr.is_aggregate:
            raise ExpressionError(f"{where}: aggregations belong in group_by(...).agg(...) or agg(...)")


def _hash_key(values: tuple[Any, ...]) -> Any:
    """Grouping / join / distinct key: ``1`` and ``1.0`` match, ``True`` and ``1`` do not."""
    out: list[tuple[str, Any]] = []
    for v in values:
        if isinstance(v, bool):
            out.append(("b", v))
        elif isinstance(v, (int, float)) or v is None:
            out.append(("n", v))
        else:
            try:
                hash(v)
                out.append((type(v).__name__, v))
            except TypeError:
                out.append(("j", canonical_json(v)))
    return tuple(out)


def _conjuncts(expr: Expr) -> list[Expr]:
    if isinstance(expr, BinOp) and expr.op == "&":
        return _conjuncts(expr.left) + _conjuncts(expr.right)
    return [expr]


def _conjoin(parts: Sequence[Expr]) -> Expr:
    out = parts[0]
    for part in parts[1:]:
        out = BinOp("&", out, part)
    return out


def _plain_column(expr: Expr) -> str | None:
    """Source column of a pure pass-through (``col("a")`` or ``col("a").alias("b")``)."""
    if isinstance(expr, Alias):
        expr = expr.expr
    return expr.name if isinstance(expr, Col) else None


def substitute(expr: Expr, mapping: Mapping[str, str]) -> Expr:
    """Rename column references in ``expr`` (structure otherwise unchanged)."""
    from datakern.analytics.expr import expr_from_dict

    def walk(node: Any) -> Any:
        if isinstance(node, dict):
            if set(node) == {"col"}:
                return {"col": mapping.get(node["col"], node["col"])}
            return {k: walk(v) for k, v in node.items()}
        if isinstance(node, list):
            return [walk(v) for v in node]
        return node

    return expr_from_dict(walk(expr.to_dict()))


class _SortKey:
    """Comparison wrapper for multi-key sorts with per-key direction and nulls placement."""

    __slots__ = ("spec", "values")

    def __init__(self, values: tuple[Any, ...], spec: tuple[tuple[bool, bool], ...]) -> None:
        self.values = values
        self.spec = spec  # (descending, nulls_last) per key

    def __lt__(self, other: _SortKey) -> bool:
        for a, b, (desc, nulls_last) in zip(self.values, other.values, self.spec, strict=True):
            if a is None or b is None:
                if a is None and b is None:
                    continue
                return (b is None) if nulls_last else (a is None)
            try:
                if a == b:
                    continue
                return bool(a > b) if desc else bool(a < b)
            except TypeError as exc:
                raise ExpressionError(f"cannot order {a!r} against {b!r}") from exc
        return False

    def __eq__(self, other: object) -> bool:
        # heapq compares decorated tuples, which test == before <: equal keys must be equal
        # here, or ties would be broken arbitrarily instead of by input order.
        if not isinstance(other, _SortKey):
            return NotImplemented
        return not (self < other or other < self)

    __hash__ = None  # type: ignore[assignment]


# --------------------------------------------------------------------------- #
# Logical plan
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, eq=False)
class Plan:
    """A node of the logical plan. ``schema`` is its output columns, in order."""

    schema: tuple[str, ...] = field(init=False)

    def inputs(self) -> tuple[Plan, ...]:
        return ()

    def to_dict(self) -> dict[str, Any]:  # pragma: no cover - abstract
        raise NotImplementedError

    def describe(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def execute(self) -> Iterator[Record]:  # pragma: no cover - abstract
        raise NotImplementedError

    def _set_schema(self, columns: Iterable[str]) -> None:
        object.__setattr__(self, "schema", tuple(columns))


@dataclass(frozen=True, eq=False)
class Scan(Plan):
    """Leaf: rows from an in-memory table or a pinned repository snapshot."""

    source: Mapping[str, Any]
    columns: tuple[str, ...]
    loader: Callable[[], Iterable[Mapping[str, Any]]] = field(repr=False)
    projection: tuple[str, ...] | None = None
    #: For in-memory tables: computes the content hash on demand (only for fingerprints).
    content_hash: Callable[[], str] | None = field(default=None, repr=False)

    def identity(self) -> dict[str, Any]:
        out = dict(self.source)
        if self.content_hash is not None:
            out["sha256"] = self.content_hash()
        return out

    def __post_init__(self) -> None:
        if self.projection is not None:
            _check_columns(self.projection, self.columns, "scan")
        self._set_schema(self.projection if self.projection is not None else self.columns)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"scan": self.identity(), "columns": list(self.columns)}
        if self.projection is not None:
            out["projection"] = list(self.projection)
        return out

    def describe(self) -> str:
        what = (
            f"{self.source['dataset']}@{self.source['snapshot'][:12]}"
            if "dataset" in self.source
            else f"records({self.source.get('rows', '?')} rows)"
        )
        cols = self.projection if self.projection is not None else self.columns
        hidden = len(self.columns) - len(cols)
        suffix = f" [{hidden} column(s) pruned]" if hidden else ""
        return f"SCAN {what} columns={list(cols)}{suffix}"

    def execute(self) -> Iterator[Record]:
        cols = self.schema
        for row in self.loader():
            yield {c: row.get(c) for c in cols}


@dataclass(frozen=True, eq=False)
class Filter(Plan):
    input: Plan
    predicate: Expr

    def __post_init__(self) -> None:
        _check_columns(self.predicate.columns(), self.input.schema, "filter")
        _no_aggregates([self.predicate], "filter")
        self._set_schema(self.input.schema)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {"filter": self.predicate.to_dict(), "input": self.input.to_dict()}

    def describe(self) -> str:
        return f"FILTER {self.predicate!r}"

    def execute(self) -> Iterator[Record]:
        pred = self.predicate.compiled()
        for row in self.input.execute():
            keep = pred(row)
            if keep is True:
                yield row
            elif keep is not False and keep is not None:
                raise ExpressionError(f"filter predicate {self.predicate!r} returned {keep!r}, not a boolean")


@dataclass(frozen=True, eq=False)
class Select(Plan):
    input: Plan
    exprs: Named

    def __post_init__(self) -> None:
        _check_columns(
            set().union(*(e.columns() for _, e in self.exprs)) if self.exprs else (),
            self.input.schema,
            "select",
        )
        _no_aggregates((e for _, e in self.exprs), "select")
        self._set_schema(n for n, _ in self.exprs)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {"select": [[n, e.to_dict()] for n, e in self.exprs], "input": self.input.to_dict()}

    def describe(self) -> str:
        return "SELECT " + ", ".join(n if _plain_column(e) == n else f"{n}={e!r}" for n, e in self.exprs)

    def execute(self) -> Iterator[Record]:
        fns = [(n, e.compiled()) for n, e in self.exprs]
        for row in self.input.execute():
            yield {n: f(row) for n, f in fns}


@dataclass(frozen=True, eq=False)
class WithColumns(Plan):
    input: Plan
    exprs: Named

    def __post_init__(self) -> None:
        _check_columns(
            set().union(*(e.columns() for _, e in self.exprs)) if self.exprs else (),
            self.input.schema,
            "with_columns",
        )
        _no_aggregates((e for _, e in self.exprs), "with_columns")
        names = list(self.input.schema)
        names += [n for n, _ in self.exprs if n not in self.input.schema]
        self._set_schema(names)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {"with_columns": [[n, e.to_dict()] for n, e in self.exprs], "input": self.input.to_dict()}

    def describe(self) -> str:
        return "WITH " + ", ".join(f"{n}={e!r}" for n, e in self.exprs)

    def execute(self) -> Iterator[Record]:
        fns = [(n, e.compiled()) for n, e in self.exprs]
        for row in self.input.execute():
            # Every expression sees the input row, not columns computed beside it.
            values = {n: f(row) for n, f in fns}
            out = dict(row)
            out.update(values)
            yield out


@dataclass(frozen=True, eq=False)
class Aggregate(Plan):
    input: Plan
    keys: tuple[str, ...]
    aggs: Named

    def __post_init__(self) -> None:
        _check_columns(self.keys, self.input.schema, "group_by")
        for name, expr in self.aggs:
            _check_columns(expr.columns(), self.input.schema, f"agg {name!r}")
            loose = _columns_outside_aggregates(expr) - set(self.keys)
            if loose:
                raise ExpressionError(
                    f"agg {name!r}: column(s) {sorted(loose)} must be aggregated or be group keys"
                )
        clash = set(self.keys) & {n for n, _ in self.aggs}
        if clash:
            raise ExpressionError(f"aggregation output(s) {sorted(clash)} collide with group keys")
        self._set_schema((*self.keys, *(n for n, _ in self.aggs)))

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_by": list(self.keys),
            "aggs": [[n, e.to_dict()] for n, e in self.aggs],
            "input": self.input.to_dict(),
        }

    def describe(self) -> str:
        aggs = ", ".join(f"{n}={e!r}" for n, e in self.aggs)
        return f"AGGREGATE by={list(self.keys)} {aggs}"

    def execute(self) -> Iterator[Record]:
        groups: dict[Any, tuple[tuple[Any, ...], list[Record]]] = {}
        for row in self.input.execute():
            values = tuple(row.get(k) for k in self.keys)
            groups.setdefault(_hash_key(values), (values, []))[1].append(row)
        if not self.keys and not groups:
            groups[()] = ((), [])  # a global aggregate over nothing still yields one row
        fns = [(n, e.compiled()) for n, e in self.aggs]
        for values, rows in groups.values():
            group = GroupRow(dict(zip(self.keys, values, strict=True)), rows)
            out = dict(group)
            for name, fn in fns:
                out[name] = fn(group)
            yield out


def _columns_outside_aggregates(expr: Expr) -> set[str]:
    if isinstance(expr, Agg):
        return set()
    if isinstance(expr, Col):
        return {expr.name}
    out: set[str] = set()
    for child in expr.children():
        out |= _columns_outside_aggregates(child)
    return out


@dataclass(frozen=True, eq=False)
class Sort(Plan):
    input: Plan
    keys: tuple[str, ...]
    descending: tuple[bool, ...]
    nulls_last: bool = True

    def __post_init__(self) -> None:
        if not self.keys:
            raise ExpressionError("sort needs at least one column")
        if len(self.descending) != len(self.keys):
            raise ExpressionError("one 'descending' flag per sort column")
        _check_columns(self.keys, self.input.schema, "sort")
        self._set_schema(self.input.schema)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def _spec(self) -> tuple[tuple[bool, bool], ...]:
        return tuple((d, self.nulls_last) for d in self.descending)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sort": list(self.keys),
            "descending": list(self.descending),
            "nulls_last": self.nulls_last,
            "input": self.input.to_dict(),
        }

    def describe(self) -> str:
        order = ", ".join(
            f"{k}{' desc' if d else ''}" for k, d in zip(self.keys, self.descending, strict=True)
        )
        return f"SORT {order}"

    def key(self) -> Callable[[Record], _SortKey]:
        keys, spec = self.keys, self._spec()
        return lambda row: _SortKey(tuple(row.get(k) for k in keys), spec)

    def execute(self) -> Iterator[Record]:
        yield from sorted(self.input.execute(), key=self.key())


@dataclass(frozen=True, eq=False)
class Limit(Plan):
    input: Plan
    n: int
    offset: int = 0

    def __post_init__(self) -> None:
        if self.n < 0 or self.offset < 0:
            raise ExpressionError("limit and offset must be >= 0")
        self._set_schema(self.input.schema)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {"limit": self.n, "offset": self.offset, "input": self.input.to_dict()}

    def describe(self) -> str:
        return f"LIMIT {self.n}" + (f" OFFSET {self.offset}" if self.offset else "")

    def execute(self) -> Iterator[Record]:
        yield from itertools.islice(self.input.execute(), self.offset, self.offset + self.n)


@dataclass(frozen=True, eq=False)
class TopK(Plan):
    """Physical-only node: ``Limit(Sort(x))`` computed with a bounded heap."""

    sort: Sort
    n: int
    offset: int = 0

    def __post_init__(self) -> None:
        self._set_schema(self.sort.schema)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.sort.input,)

    def to_dict(self) -> dict[str, Any]:
        return Limit(self.sort, self.n, self.offset).to_dict()

    def describe(self) -> str:
        return f"TOP-K {self.n + self.offset} by {self.sort.describe()[5:]}" + (
            f" OFFSET {self.offset}" if self.offset else ""
        )

    def execute(self) -> Iterator[Record]:
        # heapq.nsmallest(k, it, key) == sorted(it, key)[:k], stability included.
        best = heapq.nsmallest(self.n + self.offset, self.sort.input.execute(), key=self.sort.key())
        yield from best[self.offset :]


@dataclass(frozen=True, eq=False)
class Distinct(Plan):
    input: Plan
    subset: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if self.subset is not None:
            _check_columns(self.subset, self.input.schema, "unique")
        self._set_schema(self.input.schema)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {
            "unique": None if self.subset is None else list(self.subset),
            "input": self.input.to_dict(),
        }

    def describe(self) -> str:
        return "UNIQUE" + ("" if self.subset is None else f" on {list(self.subset)}")

    def execute(self) -> Iterator[Record]:
        cols = self.subset if self.subset is not None else self.input.schema
        seen: set[Any] = set()
        for row in self.input.execute():
            key = _hash_key(tuple(row.get(c) for c in cols))
            if key not in seen:
                seen.add(key)
                yield row


_JOINS = ("inner", "left", "semi", "anti")


@dataclass(frozen=True, eq=False)
class Join(Plan):
    left: Plan
    right: Plan
    on: tuple[str, ...]
    how: str = "inner"
    suffix: str = "_right"
    right_names: tuple[tuple[str, str], ...] = field(init=False)

    def __post_init__(self) -> None:
        if self.how not in _JOINS:
            raise ExpressionError(f"join how must be one of {_JOINS}, got {self.how!r}")
        if not self.on:
            raise ExpressionError("join needs at least one key column")
        _check_columns(self.on, self.left.schema, "join (left)")
        _check_columns(self.on, self.right.schema, "join (right)")
        mapping: list[tuple[str, str]] = []
        if self.how in ("inner", "left"):
            for c in self.right.schema:
                if c in self.on:
                    continue
                out = c + self.suffix if c in self.left.schema else c
                if out in self.left.schema:
                    raise ExpressionError(f"join: column {out!r} exists on both sides; change suffix")
                mapping.append((c, out))
        object.__setattr__(self, "right_names", tuple(mapping))
        self._set_schema((*self.left.schema, *(out for _, out in mapping)))

    def inputs(self) -> tuple[Plan, ...]:
        return (self.left, self.right)

    def to_dict(self) -> dict[str, Any]:
        return {
            "join": self.how,
            "on": list(self.on),
            "suffix": self.suffix,
            "left": self.left.to_dict(),
            "right": self.right.to_dict(),
        }

    def describe(self) -> str:
        return f"JOIN {self.how} on {list(self.on)}"

    def execute(self) -> Iterator[Record]:
        table: dict[Any, list[Record]] = {}
        for row in self.right.execute():
            values = tuple(row.get(k) for k in self.on)
            if any(v is None for v in values):
                continue  # null keys never match
            table.setdefault(_hash_key(values), []).append(row)
        empty = {out: None for _, out in self.right_names}
        for row in self.left.execute():
            values = tuple(row.get(k) for k in self.on)
            matches = [] if any(v is None for v in values) else table.get(_hash_key(values), [])
            if self.how == "semi":
                if matches:
                    yield row
            elif self.how == "anti":
                if not matches:
                    yield row
            elif matches:
                for match in matches:
                    out = dict(row)
                    out.update({o: match.get(c) for c, o in self.right_names})
                    yield out
            elif self.how == "left":
                out = dict(row)
                out.update(empty)
                yield out


@dataclass(frozen=True, eq=False)
class Rename(Plan):
    input: Plan
    mapping: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        old = [o for o, _ in self.mapping]
        _check_columns(old, self.input.schema, "rename")
        names = dict(self.mapping)
        out = [names.get(c, c) for c in self.input.schema]
        if len(set(out)) != len(out):
            raise ExpressionError(f"rename produces duplicate columns: {out}")
        self._set_schema(out)

    def inputs(self) -> tuple[Plan, ...]:
        return (self.input,)

    def to_dict(self) -> dict[str, Any]:
        return {"rename": [list(p) for p in self.mapping], "input": self.input.to_dict()}

    def describe(self) -> str:
        return "RENAME " + ", ".join(f"{a}->{b}" for a, b in self.mapping)

    def execute(self) -> Iterator[Record]:
        names = dict(self.mapping)
        for row in self.input.execute():
            yield {names.get(k, k): v for k, v in row.items()}


@dataclass(frozen=True, eq=False)
class Concat(Plan):
    parts: tuple[Plan, ...]

    def __post_init__(self) -> None:
        if len(self.parts) < 2:
            raise ExpressionError("concat needs at least two inputs")
        first = self.parts[0].schema
        for part in self.parts[1:]:
            if set(part.schema) != set(first):
                raise ExpressionError(f"concat: columns differ: {list(first)} vs {list(part.schema)}")
        self._set_schema(first)

    def inputs(self) -> tuple[Plan, ...]:
        return self.parts

    def to_dict(self) -> dict[str, Any]:
        return {"concat": [p.to_dict() for p in self.parts]}

    def describe(self) -> str:
        return f"CONCAT {len(self.parts)} inputs"

    def execute(self) -> Iterator[Record]:
        cols = self.schema
        for part in self.parts:
            for row in part.execute():
                yield {c: row.get(c) for c in cols}


# --------------------------------------------------------------------------- #
# Optimizer
# --------------------------------------------------------------------------- #
def optimize(plan: Plan) -> Plan:
    """Rewrite ``plan`` into an equivalent, cheaper physical plan."""
    plan = _pushdown_predicates(plan)
    plan = _prune(plan, set(plan.schema))
    return _topk(plan)


def _with_inputs(plan: Plan, new: Sequence[Plan]) -> Plan:
    if isinstance(plan, Join):
        return Join(new[0], new[1], plan.on, plan.how, plan.suffix)
    if isinstance(plan, Concat):
        return Concat(tuple(new))
    if isinstance(plan, TopK):
        return TopK(replace(plan.sort, input=new[0]), plan.n, plan.offset)
    if not new:
        return plan
    return replace(cast(Any, plan), input=new[0])  # type: ignore[no-any-return]


def _pushdown_predicates(plan: Plan) -> Plan:
    plan = _with_inputs(plan, [_pushdown_predicates(p) for p in plan.inputs()])
    if isinstance(plan, Filter):
        return _push_filter(plan.input, _conjuncts(plan.predicate))
    return plan


def _push_filter(child: Plan, parts: list[Expr]) -> Plan:
    """Place ``Filter(conjoin(parts))`` above ``child``, as deep as is safe.

    Only a prefix of ``parts`` ever moves below a node, so the remaining
    conjuncts are still evaluated after the ones that guard them.
    """
    if not parts:
        return child

    def split(ok: Callable[[Expr], bool]) -> tuple[list[Expr], list[Expr]]:
        n = 0
        while n < len(parts) and ok(parts[n]):
            n += 1
        return parts[:n], parts[n:]

    def stay(rest: list[Expr], below: Plan) -> Plan:
        return Filter(below, _conjoin(rest)) if rest else below

    if isinstance(child, Filter):  # merge, inner conjuncts first (they ran first)
        return _push_filter(child.input, _conjuncts(child.predicate) + parts)
    if isinstance(child, (Sort, Concat)) or (isinstance(child, Distinct) and child.subset is None):
        if isinstance(child, Concat):
            return Concat(tuple(_push_filter(p, list(parts)) for p in child.parts))
        return _with_inputs(child, [_push_filter(child.inputs()[0], parts)])
    if isinstance(child, Distinct):
        assert child.subset is not None
        subset = set(child.subset)
        down, rest = split(lambda e: e.columns() <= subset)
        if down:
            return stay(rest, replace(child, input=_push_filter(child.input, down)))
    elif isinstance(child, WithColumns):
        defined = {n for n, _ in child.exprs}
        down, rest = split(lambda e: not (e.columns() & defined))
        if down:
            return stay(rest, replace(child, input=_push_filter(child.input, down)))
    elif isinstance(child, Select):
        passthrough = {n: src for n, e in child.exprs if (src := _plain_column(e)) is not None}
        down, rest = split(lambda e: e.columns() <= set(passthrough))
        if down:
            moved = [substitute(e, passthrough) for e in down]
            return stay(rest, replace(child, input=_push_filter(child.input, moved)))
    elif isinstance(child, Rename):
        back = {new: old for old, new in child.mapping}
        moved = [substitute(e, back) for e in parts]
        return replace(child, input=_push_filter(child.input, moved))
    elif isinstance(child, Aggregate) and child.keys:
        keys = set(child.keys)
        down, rest = split(lambda e: e.columns() <= keys)
        if down:
            return stay(rest, replace(child, input=_push_filter(child.input, down)))
    elif isinstance(child, Join):
        left = set(child.left.schema)
        # Right-side columns that reach the output under their own name. Filtering
        # them below the join is only equivalent for inner joins: under a left join
        # it would turn dropped rows into null-extended ones.
        right = set(child.right.schema) - left if child.how == "inner" else set()
        down, rest = split(lambda e: e.columns() <= left or e.columns() <= right)
        if down:
            to_left = [e for e in down if e.columns() <= left]
            to_right = [e for e in down if not e.columns() <= left]
            new = Join(
                _push_filter(child.left, to_left),
                _push_filter(child.right, to_right),
                child.on,
                child.how,
                child.suffix,
            )
            return stay(rest, new)
    return Filter(child, _conjoin(parts))


def _prune(plan: Plan, required: set[str]) -> Plan:
    """Projection pushdown: each node asks its inputs only for what it uses."""
    if isinstance(plan, Scan):
        projection = tuple(c for c in plan.columns if c in required)
        return replace(plan, projection=None if len(projection) == len(plan.columns) else projection)
    if isinstance(plan, Filter):
        return replace(plan, input=_prune(plan.input, required | set(plan.predicate.columns())))
    if isinstance(plan, Select):
        kept = tuple((n, e) for n, e in plan.exprs if n in required)
        needed = set().union(*(e.columns() for _, e in kept)) if kept else set()
        return Select(_prune(plan.input, needed), kept)
    if isinstance(plan, WithColumns):
        kept = tuple((n, e) for n, e in plan.exprs if n in required)
        needed = (required - {n for n, _ in plan.exprs}) | (
            set().union(*(e.columns() for _, e in kept)) if kept else set()
        )
        child = _prune(plan.input, needed & set(plan.input.schema))
        return WithColumns(child, kept) if kept else child
    if isinstance(plan, Aggregate):
        kept = tuple((n, e) for n, e in plan.aggs if n in required)
        needed = set(plan.keys).union(*(e.columns() for _, e in kept))
        return Aggregate(_prune(plan.input, needed), plan.keys, kept)
    if isinstance(plan, Sort):
        return replace(plan, input=_prune(plan.input, required | set(plan.keys)))
    if isinstance(plan, Limit):
        return replace(plan, input=_prune(plan.input, required))
    if isinstance(plan, Distinct):
        needed = set(plan.input.schema) if plan.subset is None else required | set(plan.subset)
        return replace(plan, input=_prune(plan.input, needed))
    if isinstance(plan, Rename):
        back = {new: old for old, new in plan.mapping}
        child = _prune(plan.input, {back.get(c, c) for c in required})
        mapping = tuple((old, new) for old, new in plan.mapping if old in child.schema)
        return Rename(child, mapping) if mapping else child
    if isinstance(plan, Join):
        on = set(plan.on)
        # Keep left columns that make a required right column get its suffix, so
        # output names do not depend on what was pruned.
        clashes = {src for src, out in plan.right_names if out in required and out != src}
        left = _prune(plan.left, (required & set(plan.left.schema)) | on | clashes)
        back = {out: src for src, out in plan.right_names}
        right_needed = {back[c] for c in required if c in back} | on
        right = _prune(plan.right, right_needed)
        return Join(left, right, plan.on, plan.how, plan.suffix)
    if isinstance(plan, Concat):
        keep = [c for c in plan.schema if c in required]
        parts = []
        for part in plan.parts:
            pruned = _prune(part, set(keep))
            if set(pruned.schema) != set(keep):  # pruning leaves different extras per part
                pruned = Select(pruned, tuple((c, Col(c)) for c in keep))
            parts.append(pruned)
        return Concat(tuple(parts))
    return plan  # pragma: no cover - TopK only appears after pruning


def _topk(plan: Plan) -> Plan:
    plan = _with_inputs(plan, [_topk(p) for p in plan.inputs()])
    if isinstance(plan, Limit) and isinstance(plan.input, Sort):
        return TopK(plan.input, plan.n, plan.offset)
    return plan


def explain(plan: Plan) -> str:
    lines: list[str] = []

    def walk(node: Plan, depth: int) -> None:
        lines.append("  " * depth + node.describe())
        children = (node.sort.input,) if isinstance(node, TopK) else node.inputs()
        for child in children:
            walk(child, depth + 1)

    walk(plan, 0)
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# User API
# --------------------------------------------------------------------------- #
class LazyFrame:
    """A deferred query. Every method returns a new frame; nothing runs until :meth:`collect`."""

    __slots__ = ("_plan",)

    def __init__(self, plan: Plan) -> None:
        self._plan = plan

    # -- sources ------------------------------------------------------------------
    @classmethod
    def from_records(cls, data: Any) -> LazyFrame:
        """Wrap an in-memory table (rows are copied: later edits to ``data`` do not leak in)."""
        records = to_records(data)
        content_hash = functools.cache(lambda: fingerprint(records))
        return cls(
            Scan(
                {"rows": len(records)},
                tuple(column_names(records)),
                lambda: records,
                content_hash=content_hash,
            )
        )

    @classmethod
    def scan(cls, repo: Repository, name: str, rev: str = "HEAD") -> LazyFrame:
        """Scan dataset ``name`` as of ``rev``, pinned to that immutable snapshot."""
        snap = repo.snapshot(name, rev)
        snapshot_id = snap.id
        return cls(
            Scan(
                {"dataset": name, "snapshot": snapshot_id},
                tuple(snap.schema.names),
                lambda: repo.read_snapshot(snapshot_id),
            )
        )

    # -- plan access --------------------------------------------------------------
    @property
    def plan(self) -> Plan:
        return self._plan

    @property
    def columns(self) -> list[str]:
        """Output columns, known without running the query."""
        return list(self._plan.schema)

    @property
    def fingerprint(self) -> str:
        """SHA-256 of the logical plan, including the identity of every source."""
        return fingerprint(self._plan.to_dict())

    def sources(self) -> list[dict[str, Any]]:
        """Identities of the inputs (repository snapshots or in-memory tables): lineage."""
        out: list[dict[str, Any]] = []
        stack = [self._plan]
        while stack:
            node = stack.pop()
            if isinstance(node, Scan):
                out.append(node.identity())
            stack.extend(node.inputs())
        return sorted(out, key=canonical_json)

    def explain(self, *, optimized: bool = True) -> str:
        return explain(optimize(self._plan) if optimized else self._plan)

    def __repr__(self) -> str:
        return f"<LazyFrame columns={self.columns}>\n{self.explain(optimized=False)}"

    # -- transformations -------------------------------------------------------------
    def filter(self, *predicates: Any) -> LazyFrame:
        if not predicates:
            raise ExpressionError("filter needs a predicate")
        return LazyFrame(Filter(self._plan, _conjoin([wrap(p) for p in predicates])))

    def select(self, *exprs: Any, **named: Any) -> LazyFrame:
        pairs = as_named(exprs, **named)
        if pairs and all(e.is_aggregate for _, e in pairs):
            return LazyFrame(Aggregate(self._plan, (), tuple(pairs)))
        return LazyFrame(Select(self._plan, tuple(pairs)))

    def with_columns(self, *exprs: Any, **named: Any) -> LazyFrame:
        return LazyFrame(WithColumns(self._plan, tuple(as_named(exprs, **named))))

    def drop(self, *columns: str) -> LazyFrame:
        _check_columns(columns, self._plan.schema, "drop")
        return self.select(*(c for c in self._plan.schema if c not in columns))

    def rename(self, mapping: Mapping[str, str]) -> LazyFrame:
        return LazyFrame(Rename(self._plan, tuple(mapping.items())))

    def group_by(self, *keys: str) -> GroupBy:
        return GroupBy(self, keys)

    def agg(self, *exprs: Any, **named: Any) -> LazyFrame:
        """Aggregate the whole frame into a single row."""
        return LazyFrame(Aggregate(self._plan, (), tuple(as_named(exprs, **named))))

    def sort(self, *by: str, descending: bool | Sequence[bool] = False, nulls_last: bool = True) -> LazyFrame:
        flags = (descending,) * len(by) if isinstance(descending, bool) else tuple(descending)
        return LazyFrame(Sort(self._plan, tuple(by), flags, nulls_last))

    def limit(self, n: int) -> LazyFrame:
        return LazyFrame(Limit(self._plan, n))

    head = limit

    def slice(self, offset: int, length: int) -> LazyFrame:
        return LazyFrame(Limit(self._plan, length, offset))

    def unique(self, subset: Sequence[str] | None = None) -> LazyFrame:
        """Drop duplicate rows (by ``subset`` columns), keeping the first occurrence."""
        return LazyFrame(Distinct(self._plan, None if subset is None else tuple(subset)))

    def join(
        self, other: LazyFrame, on: str | Sequence[str], *, how: str = "inner", suffix: str = "_right"
    ) -> LazyFrame:
        keys = (on,) if isinstance(on, str) else tuple(on)
        return LazyFrame(Join(self._plan, other._plan, keys, how, suffix))

    def concat(self, *others: LazyFrame) -> LazyFrame:
        return LazyFrame(Concat((self._plan, *(o._plan for o in others))))

    # -- execution ----------------------------------------------------------------
    def iter_rows(self, *, optimize_plan: bool = True) -> Iterator[Record]:
        plan = optimize(self._plan) if optimize_plan else self._plan
        return plan.execute()

    def collect(self, *, optimize_plan: bool = True) -> Records:
        return list(self.iter_rows(optimize_plan=optimize_plan))

    def first(self) -> Record | None:
        return next(self.limit(1).iter_rows(), None)

    def count(self) -> int:
        from datakern.analytics.expr import count_rows

        row = self.agg(count_rows().alias("n")).first()
        assert row is not None
        return int(row["n"])

    def to_matrix(self, columns: Sequence[str] | None = None, *, nulls: str | float = "error") -> Matrix:
        """Numeric matrix of ``columns`` (default: all).

        ``nulls`` is ``"error"``, ``"drop"`` (skip the row) or a fill value.
        """
        from datakern.analytics.matrix import Matrix

        cols = list(columns) if columns is not None else self.columns
        return Matrix.from_records(self.select(*cols).iter_rows(), cols, nulls=nulls)


class GroupBy:
    def __init__(self, frame: LazyFrame, keys: Sequence[str]) -> None:
        if not keys:
            raise ExpressionError("group_by needs at least one key; use agg() for a global aggregate")
        _check_columns(keys, frame.plan.schema, "group_by")
        self._frame = frame
        self._keys = tuple(keys)

    def agg(self, *exprs: Any, **named: Any) -> LazyFrame:
        return LazyFrame(Aggregate(self._frame.plan, self._keys, tuple(as_named(exprs, **named))))


def from_records(data: Any) -> LazyFrame:
    return LazyFrame.from_records(data)


def scan(repo: Repository, name: str, rev: str = "HEAD") -> LazyFrame:
    return LazyFrame.scan(repo, name, rev)


__all__ = ["GroupBy", "LazyFrame", "Plan", "explain", "from_records", "optimize", "scan"]
