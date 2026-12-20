from __future__ import annotations

import datetime as dt
import zlib

import pytest

import datakern as dk
from datakern import DAG, Engine
from datakern.core import LocalCheckpointStore, MemoryCheckpointStore, ThreadExecutor
from datakern.core.checkpoint import checkpoint_key, code_fingerprint, decode_value, encode_value
from datakern.core.exceptions import CheckpointError, DAGError, NodeExecutionError


class Counter:
    """Call counter that can also inject a transient failure (not part of the fingerprint)."""

    def __init__(self) -> None:
        self.calls: dict[str, int] = {}
        self.fail_at: str | None = None

    def hit(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1


def pipeline(counter: Counter, *, scale: int = 2) -> DAG:
    dag = DAG("features")

    def raw():
        counter.hit("raw")
        return [{"id": i, "v": float(i)} for i in range(5)]

    def scaled(raw):
        counter.hit("scaled")
        if counter.fail_at == "scaled":
            raise RuntimeError("boom")
        return [dict(r, v=r["v"] * scale) for r in raw]

    def total(raw):
        counter.hit("total")
        return sum(r["v"] for r in raw)

    def report(scaled, total):
        counter.hit("report")
        if counter.fail_at == "report":
            raise RuntimeError("boom")
        return {"n": len(scaled), "total": total, "max": max(r["v"] for r in scaled)}

    dag.add("raw", raw)
    dag.add("scaled", scaled, depends_on=["raw"], version=f"scale={scale}")
    dag.add("total", total, depends_on=["raw"])
    dag.add("report", report, depends_on=["scaled", "total"])
    return dag


def test_second_run_is_fully_cached():
    counter, store = Counter(), MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    first = engine.run(pipeline(counter))
    second = engine.run(pipeline(counter))
    assert first["report"] == second["report"] == {"n": 5, "total": 10.0, "max": 8.0}
    assert counter.calls == {"raw": 1, "scaled": 1, "total": 1, "report": 1}
    assert sorted(second.cached) == ["raw", "report", "scaled", "total"]
    assert second.computed == []
    assert len(store) == 4


def test_version_change_invalidates_only_downstream():
    counter, store = Counter(), MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    engine.run(pipeline(counter, scale=2))
    result = engine.run(pipeline(counter, scale=3))
    assert sorted(result.computed) == ["report", "scaled"]
    assert sorted(result.cached) == ["raw", "total"]
    assert result["report"]["max"] == 12.0


def test_resume_after_failure_skips_valid_nodes():
    counter, store = Counter(), MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    counter.fail_at = "report"
    with pytest.raises(NodeExecutionError) as info:
        engine.run(pipeline(counter))
    partial = info.value.partial
    assert set(partial.outputs) == {"raw", "scaled", "total"}
    assert partial.record.status == "failed"
    assert partial.record.nodes["report"].status == "failed"

    counter.fail_at = None
    resumed = engine.run(pipeline(counter))
    assert resumed.computed == ["report"]
    assert counter.calls == {"raw": 1, "scaled": 1, "total": 1, "report": 2}


def test_failure_in_stage_still_checkpoints_siblings():
    counter, store = Counter(), MemoryCheckpointStore()
    engine = Engine(ThreadExecutor(max_workers=2), checkpoints=store)
    try:
        counter.fail_at = "scaled"
        with pytest.raises(NodeExecutionError):
            engine.run(pipeline(counter))
        counter.fail_at = None
        resumed = engine.run(pipeline(counter))
    finally:
        engine.executor.shutdown()
    assert "total" in resumed.cached and "raw" in resumed.cached
    assert counter.calls["total"] == 1


def test_force_recomputes_but_unchanged_output_keeps_downstream_cached():
    counter, store = Counter(), MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    engine.run(pipeline(counter))
    result = engine.run(pipeline(counter), force=["raw"])
    assert result.computed == ["raw"]
    assert sorted(result.cached) == ["report", "scaled", "total"]
    with pytest.raises(DAGError):
        engine.run(pipeline(counter), force=["ghost"])


def test_volatile_and_disabled_checkpoints():
    calls = []
    dag = DAG()
    dag.add("source", lambda: calls.append("s") or 1, volatile=True)
    dag.add("derived", lambda source: source + 1, depends_on=["source"])
    dag.add("scratch", lambda derived: derived * 2, depends_on=["derived"], checkpoint=False)
    store = MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    engine.run(dag)
    second = engine.run(dag)
    assert calls == ["s", "s"]
    assert second.cached == ["derived"]  # same volatile output -> derived reused
    assert second.computed == ["source", "scratch"]
    assert len(store) == 1


def test_seeded_inputs_participate_in_keys():
    store = MemoryCheckpointStore()
    dag = DAG()
    dag.add("raw", lambda: [0])
    dag.add("n", lambda raw: len(raw), depends_on=["raw"])
    engine = Engine(checkpoints=store)
    assert engine.run(dag, inputs={"raw": [1, 2]})["n"] == 2
    again = engine.run(dag, inputs={"raw": [1, 2]})
    assert again.cached == ["n"]
    assert engine.run(dag, inputs={"raw": [1, 2, 3]})["n"] == 3


def test_unencodable_output_is_not_checkpointed_and_breaks_cache_downstream(caplog):
    class Opaque:
        def __reduce__(self):
            raise TypeError("nope")

    dag = DAG()
    dag.add("obj", lambda: Opaque())
    dag.add("use", lambda obj: 1, depends_on=["obj"])
    store = MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    engine.run(dag)
    again = engine.run(dag)
    assert again.computed == ["obj", "use"]  # input identity cannot be verified
    assert "not checkpointable" in caplog.text


def test_pickle_codec_for_arbitrary_objects():
    dag = DAG()
    dag.add("model", lambda: {1, 2, 3}, codec="pickle")
    store = MemoryCheckpointStore()
    engine = Engine(checkpoints=store)
    engine.run(dag)
    assert engine.run(dag)["model"] == {1, 2, 3}
    with pytest.raises(DAGError):
        dag.add("bad", lambda: 1, codec="yaml")


def test_codecs_roundtrip_and_reject():
    value = {"d": dt.date(2025, 1, 1), "rows": [{"a": 1.5}]}
    assert decode_value(encode_value(value, "json"), "json") == value
    with pytest.raises(CheckpointError):
        encode_value({1, 2}, "json")
    with pytest.raises(CheckpointError):
        encode_value(1, "xml")


def test_keys_depend_on_every_component():
    base = checkpoint_key("n", "c", None, {"a": "1"})
    assert base != checkpoint_key("m", "c", None, {"a": "1"})
    assert base != checkpoint_key("n", "d", None, {"a": "1"})
    assert base != checkpoint_key("n", "c", "2", {"a": "1"})
    assert base != checkpoint_key("n", "c", None, {"a": "2"})
    assert base == checkpoint_key("n", "c", None, {"a": "1"})

    def f(x):
        return x + 1

    def g(x):
        return x + 2

    assert code_fingerprint(f) != code_fingerprint(g)


def test_local_store_persists_and_discards_corruption(tmp_path):
    counter = Counter()
    engine = Engine.local(tmp_path)
    engine.run(pipeline(counter))
    store = engine.checkpoints
    assert isinstance(store, LocalCheckpointStore)
    keys = list(store.keys())
    assert len(keys) == 4

    # A fresh engine (new process in practice) resumes from disk.
    assert len(Engine.local(tmp_path).run(pipeline(counter)).cached) == 4

    victim = store._path(keys[0])
    victim.write_bytes(zlib.compress(b'{"key":"x"}\0garbage'))
    result = Engine.local(tmp_path).run(pipeline(counter))
    assert len(result.computed) >= 1
    assert result["report"]["total"] == 10.0
    assert store.clear() == 4


def test_run_records_capture_lineage(tmp_path):
    repo = dk.init(tmp_path)
    repo.commit("seed", data={"events": [{"v": 1}, {"v": 2}]})
    counter = Counter()
    dag = pipeline(counter)
    first = dk.run(dag, metadata={"trigger": "test"})
    second = dk.run(dag)

    runs = repo.runs()
    assert [r.execution_id for r in runs] == [first.execution_id, second.execution_id]
    record = runs[-1]
    assert record.status == "succeeded"
    assert record.metadata == {}
    assert runs[0].metadata == {"trigger": "test"}
    lineage = record.lineage_of("report")
    assert {i["node"] for i in lineage["inputs"]} == {"scaled", "total"}
    assert record.nodes["report"].input_hashes["total"] == record.nodes["total"].output_hash
    assert record.nodes["report"].output_hash == runs[0].nodes["report"].output_hash
    assert (repo.dir / "checkpoints").is_dir()


def test_captured_parameters_are_part_of_the_fingerprint():
    def make(threshold, *, label="a"):
        def node(x=threshold, *, tag=label):
            return x

        return node

    assert code_fingerprint(make(1)) == code_fingerprint(make(1))
    assert code_fingerprint(make(1)) != code_fingerprint(make(2))
    assert code_fingerprint(make(1)) != code_fingerprint(make(1, label="b"))

    def closure(factor):
        return lambda raw: raw * factor

    assert code_fingerprint(closure(2)) != code_fingerprint(closure(3))
