"""The optimizer must never change a result nor introduce an error.

Random plans (filters with guarded casts, derived columns, projections,
renames, sorts, limits, distinct, group-bys, joins of every kind, concats) run
over random tables with nulls, with and without optimization. Whenever the
unoptimized plan succeeds, the optimized one must return exactly the same rows
in the same order.
"""

from __future__ import annotations

import contextlib
import random
from typing import Any

import pytest

from datakern.analytics import LazyFrame, col, count_rows, from_records, when
from datakern.analytics.expr import Expr
from datakern.core.exceptions import ExpressionError

pytestmark = pytest.mark.adversary

SEEDS = range(int(__import__("os").environ.get("DK_FUZZ_SEEDS", "400")))


def table(rng: random.Random, n: int) -> list[dict[str, Any]]:
    rows = []
    for i in range(n):
        rows.append(
            {
                "k": rng.choice(["a", "b", "c", None]),
                "g": rng.randint(0, 3),
                "x": rng.choice([None, *range(-3, 6)]),
                "y": rng.choice([None, 0.5, 1.5, -2.0, 3.25]),
                "s": rng.choice(["7", "12", "nan?", None, "3"]),
                "flag": rng.choice([True, False, None]),
                "i": i,
            }
        )
    return rows


def numeric(cols: list[str]) -> list[str]:
    return [c for c in cols if c in ("x", "y", "g", "i") or c.startswith("d")]


def predicate(rng: random.Random, cols: list[str]) -> Expr | None:
    nums = numeric(cols)
    options: list[Expr] = []
    if nums:
        c = rng.choice(nums)
        options += [col(c) > rng.randint(-2, 4), col(c).is_null(), col(c).between(-1, 3)]
    if "k" in cols:
        options += [col("k") == rng.choice(["a", "b"]), col("k").is_in(["a", "c"])]
    if "flag" in cols:
        options.append(col("flag"))
    if "s" in cols:
        # A guarded cast: only valid after the guard. Reordering would raise.
        options.append(col("s").is_in(["7", "12", "3"]) & (col("s").cast("int64") > 5))
    if not options:
        return None
    pred = rng.choice(options)
    if rng.random() < 0.5 and len(options) > 1:
        other = rng.choice(options)
        pred = (pred & other) if rng.random() < 0.6 else (pred | ~other)
    return pred


def derived(rng: random.Random, cols: list[str], n: int) -> tuple[str, Expr] | None:
    nums = numeric(cols)
    if not nums:
        return None
    a, b = rng.choice(nums), rng.choice(nums)
    expr = rng.choice(
        [
            col(a) + col(b),
            col(a) * 2 - col(b),
            col(a) / col(b),
            when(col(a) > 1).then(col(b)).otherwise(-1),
            col(a).fill_null(0).abs(),
        ]
    )
    return f"d{n}", expr


OPS = ["filter", "filter", "with", "select", "rename", "sort", "limit", "unique", "agg", "join", "concat"]


def build(rng: random.Random, base: list[dict[str, Any]], depth: int = 0) -> LazyFrame:
    lf = from_records(base)
    for step in range(rng.randint(1, 6)):
        cols = lf.columns
        if not cols:
            break
        op = rng.choice(OPS)
        try:
            if op == "filter" and (p := predicate(rng, cols)) is not None:
                lf = lf.filter(p)
            elif op == "with" and (d := derived(rng, cols, step)) is not None:
                lf = lf.with_columns(d[1].alias(d[0]))
            elif op == "select":
                keep = rng.sample(cols, rng.randint(1, len(cols)))
                lf = lf.select(*[col(c).alias(c + "_") if rng.random() < 0.2 else col(c) for c in keep])
            elif op == "rename" and "k" in cols and "kk" not in cols:
                lf = lf.rename({"k": "kk"})
            elif op == "sort":
                by = rng.sample(cols, rng.randint(1, min(2, len(cols))))
                lf = lf.sort(*by, descending=[rng.random() < 0.5 for _ in by], nulls_last=rng.random() < 0.7)
                if rng.random() < 0.6:
                    lf = lf.limit(rng.randint(0, 8)) if rng.random() < 0.7 else lf.slice(rng.randint(0, 3), 5)
            elif op == "limit":
                lf = lf.limit(rng.randint(0, 15))
            elif op == "unique":
                lf = lf.unique(None if rng.random() < 0.5 else rng.sample(cols, 1))
            elif op == "agg" and "g" in cols:
                nums = [c for c in numeric(cols) if c != "g"]
                aggs: list[Expr] = [count_rows().alias("n")]
                if nums:
                    aggs.append(col(rng.choice(nums)).sum().alias("total"))
                    aggs.append(col(rng.choice(nums)).max().alias("top"))
                lf = lf.group_by("g").agg(*aggs)
            elif op == "join" and depth == 0 and "g" in cols:
                other = build(rng, table(rng, rng.randint(0, 12)), depth + 1)
                if "g" in other.columns:
                    lf = lf.join(other, "g", how=rng.choice(["inner", "left", "semi", "anti"]))
            elif op == "concat" and (p := predicate(rng, cols)) is not None:
                lf = lf.concat(lf.filter(p))
        except ExpressionError:
            continue  # an invalid plan for this schema (e.g. suffix clash); try another step
    return lf


@pytest.mark.parametrize("seed", SEEDS)
def test_optimized_equals_unoptimized(seed):
    rng = random.Random(seed)
    lf = build(rng, table(rng, rng.randint(0, 40)))
    try:
        expected = lf.collect(optimize_plan=False)
    except ExpressionError:
        with contextlib.suppress(ExpressionError):
            lf.collect()
        return  # an error-free optimized run is allowed when the reference raised
    assert lf.collect() == expected, lf.explain(optimized=False) + "\n---\n" + lf.explain()


def test_guarded_cast_is_never_reordered():
    rows = [{"kind": "num", "v": "5"}, {"kind": "txt", "v": "abc"}]
    lf = (
        from_records(rows)
        .with_columns(n=col("kind").str_len())
        .filter((col("kind") == "num") & (col("v").cast("int64") > 1))
    )
    assert lf.collect() == [{"kind": "num", "v": "5", "n": 3}]
