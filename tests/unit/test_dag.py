from __future__ import annotations

import threading

import pytest

from datakern import DAG, Engine
from datakern.core import ThreadExecutor, plan
from datakern.core.exceptions import CycleError, DAGError, NodeExecutionError


def build() -> DAG:
    dag = DAG("features")

    @dag.node()
    def raw():
        return [1, 2, 3]

    @dag.node(depends_on=["raw"])
    def doubled(raw):
        return [x * 2 for x in raw]

    @dag.node(depends_on=["raw"])
    def total(raw):
        return sum(raw)

    @dag.node(depends_on=["doubled", "total"])
    def report(doubled, total):
        return {"doubled": doubled, "total": total}

    return dag


def test_topological_order_and_levels():
    dag = build()
    order = dag.topological_order()
    assert order.index("raw") < order.index("doubled") < order.index("report")
    assert dag.levels() == [["raw"], ["doubled", "total"], ["report"]]
    assert plan(dag).order == ["raw", "doubled", "total", "report"]


def test_upstream_downstream_subgraph():
    dag = build()
    assert dag.upstream("report") == {"raw", "doubled", "total"}
    assert dag.downstream("raw") == {"doubled", "total", "report"}
    assert set(dag.subgraph(["total"]).nodes) == {"raw", "total"}


def test_engine_runs_and_respects_targets_and_inputs():
    result = Engine().run(build())
    assert result["report"] == {"doubled": [2, 4, 6], "total": 6}
    assert result.execution_id.startswith("run_")

    partial = Engine().run(build(), targets=["total"])
    assert set(partial.outputs) == {"raw", "total"}

    seeded = Engine().run(build(), inputs={"raw": [10]})
    assert seeded["report"] == {"doubled": [20], "total": 10}
    assert "raw" not in seeded.order


def test_thread_executor_runs_stage_in_parallel():
    barrier = threading.Barrier(2, timeout=5)
    dag = DAG()
    dag.add("a", lambda: (barrier.wait(), "a")[1])
    dag.add("b", lambda: (barrier.wait(), "b")[1])
    dag.add("c", lambda a, b: a + b, depends_on=["a", "b"])
    executor = ThreadExecutor(max_workers=2)
    try:
        assert Engine(executor).run(dag)["c"] == "ab"
    finally:
        executor.shutdown()


def test_cycles_and_bad_graphs_are_rejected():
    dag = DAG()
    dag.add("a", lambda b: b, depends_on=["b"])
    dag.add("b", lambda a: a, depends_on=["a"])
    with pytest.raises(CycleError):
        dag.validate()
    with pytest.raises(CycleError):
        DAG().add("x", lambda x: x, depends_on=["x"])

    missing = DAG()
    missing.add("a", lambda ghost: ghost, depends_on=["ghost"])
    with pytest.raises(DAGError):
        missing.validate()

    dup = DAG()
    dup.add("a", lambda: 1)
    with pytest.raises(DAGError):
        dup.add("a", lambda: 2)
    with pytest.raises(DAGError):
        dup.add("not-valid", lambda: 1)


def test_node_failure_is_wrapped():
    dag = DAG()
    dag.add("boom", lambda: 1 / 0)
    with pytest.raises(NodeExecutionError) as info:
        Engine().run(dag)
    assert info.value.node == "boom"
    assert isinstance(info.value.cause, ZeroDivisionError)


def test_critical_path():
    dag = build()
    path, total = dag.critical_path({"raw": 1, "doubled": 5, "total": 2, "report": 1})
    assert path == ["raw", "doubled", "report"]
    assert total == 7
    hinted = DAG()
    hinted.add("a", lambda: 1, resources={"expected_duration_s": 3})
    hinted.add("b", lambda: 1)
    hinted.add("c", lambda a, b: 1, depends_on=["a", "b"])
    assert hinted.critical_path() == (["a", "c"], 4.0)
    assert DAG().critical_path() == ([], 0.0)
