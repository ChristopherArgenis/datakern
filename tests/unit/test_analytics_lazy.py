from __future__ import annotations

import datetime as dt
import math

import pytest

import datakern as dk
from datakern.analytics import (
    LazyFrame,
    Matrix,
    coalesce,
    col,
    count_rows,
    expr_from_dict,
    from_records,
    lit,
    when,
)
from datakern.analytics.lazy import Scan, TopK
from datakern.core.exceptions import ExpressionError

ROWS = [
    {"id": 1, "country": "MX", "price": 10.0, "qty": 2, "tag": "a"},
    {"id": 2, "country": "US", "price": 5.0, "qty": None, "tag": "b"},
    {"id": 3, "country": "MX", "price": 7.5, "qty": 4, "tag": None},
    {"id": 4, "country": None, "price": 1.0, "qty": 1, "tag": "a"},
    {"id": 5, "country": "US", "price": 20.0, "qty": 0, "tag": "c"},
]


# --------------------------------------------------------------------------- #
# Expressions
# --------------------------------------------------------------------------- #
def test_arithmetic_nulls_and_safe_division():
    row = {"a": 6, "b": 0, "n": None}
    assert (col("a") + 1).evaluate(row) == 7
    assert (2 * col("a") - 1).evaluate(row) == 11
    assert (col("a") / col("b")).evaluate(row) is None  # no ZeroDivisionError, no inf
    assert (col("a") + col("n")).evaluate(row) is None
    assert (col("a") ** 2).evaluate(row) == 36
    assert (-col("a")).evaluate(row) == -6


def test_three_valued_logic():
    t, f, n = lit(True), lit(False), lit(None)
    assert (t & n).evaluate({}) is None
    assert (f & n).evaluate({}) is False
    assert (t | n).evaluate({}) is True
    assert (f | n).evaluate({}) is None
    assert (~n).evaluate({}) is None
    assert (col("x") == 1).evaluate({"x": None}) is None


def test_type_errors_are_explicit():
    with pytest.raises(ExpressionError):
        (col("a") < 1).evaluate({"a": "x"})
    with pytest.raises(ExpressionError):
        (col("a") + 1).evaluate({"a": True})
    with pytest.raises(ExpressionError):
        (col("a") & True).evaluate({"a": 1})
    with pytest.raises(ExpressionError):
        col("s").cast("int64").evaluate({"s": "abc"})


def test_expressions_refuse_python_boolean_logic():
    with pytest.raises(TypeError, match=r"&, \| and ~"):
        bool(col("a") > 1)
    with pytest.raises(TypeError):
        _ = (col("a") > 1) and (col("b") > 1)


def test_functions():
    row = {"s": "  Hola ", "d": "2025-03-14", "n": None, "x": -2.567, "v": "b"}
    assert col("s").strip().lower().evaluate(row) == "hola"
    assert col("s").str_len().evaluate(row) == 7
    assert col("s").contains("ol").evaluate(row) is True
    assert col("d").year().evaluate(row) == 2025 and col("d").month().evaluate(row) == 3
    assert col("d").cast("date").evaluate(row) == dt.date(2025, 3, 14)
    assert col("n").fill_null(0).evaluate(row) == 0
    assert coalesce(col("n"), col("v"), "z").evaluate(row) == "b"
    assert col("x").abs().round(1).evaluate(row) == 2.6
    assert col("v").is_in(["a", "b"]).evaluate(row) is True
    assert col("n").is_in(["a"]).evaluate(row) is None
    assert col("x").between(-3, 0).evaluate(row) is True
    assert lit(-1).sqrt().evaluate({}) is None and lit(0).log().evaluate({}) is None
    assert col("n").is_null().evaluate(row) is True
    tier = when(col("x") > 0).then("pos").when(col("x") < 0).then("neg").otherwise("zero")
    assert tier.evaluate(row) == "neg"
    assert when(col("x") > 0).then(1).end().evaluate(row) is None


def test_is_in_distinguishes_booleans_from_numbers():
    assert col("x").is_in([1]).evaluate({"x": True}) is False
    assert col("x").is_in([1]).evaluate({"x": 1.0}) is True


def test_round_trip_and_fingerprint():
    exprs = [
        (col("a") * 2 + lit(1.5)).alias("z"),
        when(col("k").is_in(["x", "y"]) & ~col("f")).then(col("a").cast("float64")).otherwise(None),
        col("a").quantile(0.9),
        count_rows(),
        coalesce(col("a"), 0),
        lit(dt.date(2024, 1, 1)) <= col("d"),
    ]
    for expr in exprs:
        again = expr_from_dict(expr.to_dict())
        assert again.same_as(expr)
        assert again.fingerprint == expr.fingerprint
    assert (col("a") + 1).fingerprint != (col("a") + 2).fingerprint


def test_untrusted_expression_dicts_are_rejected():
    for bad in (
        {"fn": "__import__", "args": []},
        {"op": "exec", "args": [{"lit": 1}, {"lit": 2}]},
        {"col": "a", "extra": 1},
        {"agg": "sum", "expr": {"agg": "sum", "expr": {"col": "a"}}},
        {"weird": 1},
    ):
        with pytest.raises(ExpressionError):
            expr_from_dict(bad)
    deep: dict = {"col": "a"}
    for _ in range(400):
        deep = {"op": "not", "args": [deep]}
    with pytest.raises(ExpressionError, match="deeply"):
        expr_from_dict(deep)


# --------------------------------------------------------------------------- #
# LazyFrame
# --------------------------------------------------------------------------- #
def test_nothing_runs_until_collect():
    calls = []

    def loader():
        calls.append(1)
        return ROWS

    lf = LazyFrame(Scan({"rows": 5}, tuple(ROWS[0]), loader)).filter(col("price") > 6).select("id")
    assert lf.columns == ["id"] and calls == []
    assert lf.collect() == [{"id": 1}, {"id": 3}, {"id": 5}]
    assert calls == [1]


def test_unknown_columns_fail_while_building():
    lf = from_records(ROWS)
    with pytest.raises(ExpressionError, match="unknown column"):
        lf.filter(col("prize") > 1)
    with pytest.raises(ExpressionError, match="unknown column"):
        lf.group_by("nation")
    with pytest.raises(ExpressionError, match="aggregations belong"):
        lf.with_columns(total=col("price").sum())
    with pytest.raises(ExpressionError, match="must be aggregated"):
        lf.group_by("country").agg(col("price"))
    with pytest.raises(ExpressionError, match="alias"):
        lf.select(lit(2) * col("price"))


def test_source_rows_are_copied():
    data = [{"a": 1}]
    lf = from_records(data)
    data.append({"a": 2})
    data[0]["a"] = 99
    assert lf.collect() == [{"a": 1}]
    out = lf.collect()
    out[0]["a"] = -1
    assert lf.collect() == [{"a": 1}]


def test_filter_select_with_columns_and_drop():
    lf = (
        from_records(ROWS)
        .with_columns(revenue=col("price") * col("qty"))
        .filter(col("revenue") > 0)
        .drop("tag")
    )
    assert lf.columns == ["id", "country", "price", "qty", "revenue"]
    assert [r["id"] for r in lf.collect()] == [1, 3, 4]
    # with_columns expressions all see the input row
    swapped = from_records([{"a": 1, "b": 2}]).with_columns(a=col("b"), b=col("a")).collect()
    assert swapped == [{"a": 2, "b": 1}]


def test_group_by_aggregations():
    out = (
        from_records(ROWS)
        .group_by("country")
        .agg(
            n=count_rows(),
            qty=col("qty").sum(),
            avg=col("price").mean(),
            best=col("price").max(),
            tags=col("tag").n_unique(),
            share=col("price").sum() / 37.5,
        )
        .collect()
    )
    by = {r["country"]: r for r in out}
    assert [r["country"] for r in out] == ["MX", "US", None]  # first-appearance order
    assert by["MX"] == {
        "country": "MX",
        "n": 2,
        "qty": 6,
        "avg": 8.75,
        "best": 10.0,
        "tags": 1,
        "share": pytest.approx(17.5 / 37.5),
    }
    assert by["US"]["qty"] == 0 and by["US"]["n"] == 2
    assert by[None]["n"] == 1


def test_global_aggregate_over_empty_input_yields_one_row():
    lf = from_records(ROWS).filter(col("price") > 1000)
    assert lf.agg(n=count_rows(), total=col("price").sum(), avg=col("price").mean()).collect() == [
        {"n": 0, "total": 0, "avg": None}
    ]
    assert lf.group_by("country").agg(n=count_rows()).collect() == []
    assert from_records(ROWS).count() == 5


def test_statistics():
    values = [{"v": v} for v in [1, 2, 3, 4, 100, None]]
    out = (
        from_records(values)
        .agg(
            med=col("v").median(),
            q=col("v").quantile(0.25),
            std=col("v").std(),
            first=col("v").first(),
            last=col("v").last(),
        )
        .collect()[0]
    )
    assert out["med"] == 3 and out["q"] == 2 and out["first"] == 1 and out["last"] == 100
    assert math.isclose(out["std"], math.sqrt(7610 / 4))


def test_sort_is_stable_with_nulls_last_and_mixed_directions():
    out = from_records(ROWS).sort("country", "price", descending=[False, True]).select("id").collect()
    assert [r["id"] for r in out] == [1, 3, 5, 2, 4]
    first_nulls = from_records(ROWS).sort("country", nulls_last=False).collect()
    assert first_nulls[0]["id"] == 4
    with pytest.raises(ExpressionError, match="cannot order"):
        from_records([{"a": 1}, {"a": "x"}]).sort("a").collect()


def test_limit_slice_and_topk_equal_full_sort():
    rows = [{"k": i % 7, "i": i} for i in range(200)]
    lf = from_records(rows).sort("k", descending=True)
    assert lf.limit(10).collect() == lf.collect()[:10]
    assert lf.slice(5, 10).collect() == lf.collect()[5:15]
    assert isinstance(_physical(lf.limit(10)), TopK)


def _physical(lf: LazyFrame):
    from datakern.analytics.lazy import optimize

    return optimize(lf.plan)


def test_limit_stops_reading_early():
    seen = []

    def gen():
        for i in range(10_000):
            seen.append(i)
            yield {"i": i}

    lf = LazyFrame(Scan({"rows": "stream"}, ("i",), gen)).filter(col("i") % 2 == 0).limit(3)
    assert lf.collect() == [{"i": 0}, {"i": 2}, {"i": 4}]
    assert len(seen) == 5


def test_unique_and_joins():
    left = from_records([{"k": 1, "a": "x"}, {"k": 2, "a": "y"}, {"k": None, "a": "z"}, {"k": 1, "a": "x"}])
    right = from_records(
        [{"k": 1, "a": "R1"}, {"k": 1, "a": "R2"}, {"k": 3, "a": "R3"}, {"k": None, "a": "RN"}]
    )
    assert left.unique().collect() == [{"k": 1, "a": "x"}, {"k": 2, "a": "y"}, {"k": None, "a": "z"}]
    assert left.unique(["a"]).count() == 3
    inner = left.join(right, "k").collect()
    assert inner[:2] == [{"k": 1, "a": "x", "a_right": "R1"}, {"k": 1, "a": "x", "a_right": "R2"}]
    assert len(inner) == 4  # null keys never match
    lj = left.join(right, "k", how="left").collect()
    assert {"k": 2, "a": "y", "a_right": None} in lj and {"k": None, "a": "z", "a_right": None} in lj
    assert [r["k"] for r in left.join(right, "k", how="semi").collect()] == [1, 1]
    assert [r["k"] for r in left.join(right, "k", how="anti").collect()] == [2, None]


def test_rename_and_concat():
    a = from_records([{"x": 1, "y": 2}])
    b = from_records([{"y": 4, "x": 3}])
    assert a.concat(b).collect() == [{"x": 1, "y": 2}, {"x": 3, "y": 4}]
    assert a.rename({"x": "z"}).columns == ["z", "y"]
    with pytest.raises(ExpressionError):
        a.concat(from_records([{"x": 1}]))


def test_explain_shows_pushdowns():
    lf = (
        from_records(ROWS)
        .with_columns(revenue=col("price") * col("qty"))
        .sort("revenue", descending=True)
        .filter(col("country") == "MX")
        .select("id", "revenue")
        .limit(1)
    )
    unoptimized, optimized = lf.explain(optimized=False), lf.explain()
    assert unoptimized.index("FILTER") < unoptimized.index("SORT")
    lines = optimized.splitlines()
    assert lines[-2].strip().startswith("FILTER") and lines[-1].strip().startswith("SCAN")
    assert "pruned" in lines[-1]
    assert lf.collect() == lf.collect(optimize_plan=False) == [{"id": 3, "revenue": 30.0}]


def test_join_pushdown_respects_join_semantics():
    orders = from_records([{"k": 1, "amount": 5}, {"k": 2, "amount": 50}, {"k": 3, "amount": 7}])
    users = from_records([{"k": 1, "country": "MX"}, {"k": 2, "country": "US"}])
    pred = (col("amount") > 6) & (col("country") == "US")
    inner = orders.join(users, on="k").filter(pred)
    plan = inner.explain().splitlines()
    assert plan[0].startswith("JOIN") and sum(line.strip().startswith("FILTER") for line in plan) == 2
    assert inner.collect() == inner.collect(optimize_plan=False) == [{"k": 2, "amount": 50, "country": "US"}]
    # Under a left join a filter on right columns must stay above it: pushing it
    # down would keep k=3 as a null-extended row instead of dropping it.
    left = orders.join(users, on="k", how="left").filter(col("country").is_null())
    assert left.explain().startswith("FILTER")
    assert left.collect() == left.collect(optimize_plan=False) == [{"k": 3, "amount": 7, "country": None}]


def test_fingerprint_pins_sources(repo):
    repo.commit("v1", data={"t": [{"a": 1}, {"a": 2}]})
    q1 = dk.LazyFrame.scan(repo, "t").filter(col("a") > 1)
    same = dk.LazyFrame.scan(repo, "t").filter(col("a") > 1)
    assert q1.fingerprint == same.fingerprint
    repo.commit("v2", data={"t": [{"a": 1}, {"a": 2}, {"a": 3}]})
    q2 = dk.LazyFrame.scan(repo, "t").filter(col("a") > 1)
    assert q2.fingerprint != q1.fingerprint
    assert q1.collect() == [{"a": 2}]  # still reads the snapshot it was built on
    assert q2.collect() == [{"a": 2}, {"a": 3}]
    assert q1.sources() == [{"dataset": "t", "snapshot": repo.snapshot("t", "HEAD~1").id}]
    assert from_records([{"a": 1}]).fingerprint == from_records([{"a": 1}]).fingerprint
    assert from_records([{"a": 1}]).fingerprint != from_records([{"a": 2}]).fingerprint


def test_top_level_shortcuts(tmp_path):
    dk.init(tmp_path)
    dk.commit("rows", data={"orders": ROWS})
    out = dk.lazy("orders").filter(dk.col("country") == "US").agg(n=dk.count_rows()).collect()
    assert out == [{"n": 2}]


def test_matrix():
    m = from_records(ROWS).filter(col("qty").is_not_null()).to_matrix(["price", "qty"])
    assert m.shape == (4, 2)
    assert m.T.shape == (2, 4)
    gram = m.T @ m
    assert gram.shape == (2, 2) and gram.rows[0][0] == pytest.approx(10**2 + 7.5**2 + 1 + 20**2)
    z, means, _stds = m.standardize()
    assert [round(v, 9) for v in z.column_means()] == [0, 0]
    assert means[0] == pytest.approx(9.625)
    with pytest.raises(ExpressionError, match="nulls"):
        from_records(ROWS).to_matrix(["qty"])
    assert from_records(ROWS).to_matrix(["qty"], nulls="drop").shape == (4, 1)
    assert from_records(ROWS).to_matrix(["qty"], nulls=0).column("qty") == [2, 0, 4, 1, 0]
    with pytest.raises(ExpressionError, match="not numeric"):
        from_records(ROWS).to_matrix(["tag"], nulls=0)
    assert Matrix([[1, 2]], ["a", "b"]).to_records() == [{"a": 1.0, "b": 2.0}]
