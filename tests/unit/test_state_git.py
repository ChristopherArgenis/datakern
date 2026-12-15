from __future__ import annotations

import json
import threading
import zlib

import pytest

import datakern as dk
from datakern import ContractViolationError, Repository
from datakern.core.exceptions import (
    DirtyStateError,
    NothingToCommitError,
    ObjectIntegrityError,
    RefExistsError,
    RefNotFoundError,
    RepositoryNotFoundError,
)


def test_init_is_idempotent_and_discoverable(tmp_path):
    Repository.init(tmp_path)
    Repository.init(tmp_path)
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    assert Repository.discover(nested).root == tmp_path.resolve()
    with pytest.raises(RepositoryNotFoundError):
        Repository.open(tmp_path / "a")


def test_empty_repository(repo):
    assert repo.current_branch() == "main"
    assert repo.head_commit_id() is None
    assert repo.log() == []
    assert repo.tree() == {}
    with pytest.raises(NothingToCommitError):
        repo.commit("nothing")


def test_commit_and_read_back(repo, rows):
    c = repo.commit("first", data={"users": rows})
    assert repo.head_commit_id() == c.id
    assert c.parents == ()
    assert repo.read("users") == rows
    snap = repo.snapshot("users")
    assert snap.row_count == 3
    assert snap.schema.field("session_count").type is dk.DataType.INT64
    assert snap.stats["session_count"]["mean"] == pytest.approx(5.0)


def test_identical_data_is_deduplicated(repo, rows):
    repo.commit("first", data={"users": rows})
    objects_before = sum(1 for _ in (repo.dir / "objects").glob("*/*"))
    with pytest.raises(NothingToCommitError):
        repo.commit("same", data={"users": list(rows)})
    assert sum(1 for _ in (repo.dir / "objects").glob("*/*")) == objects_before


def test_data_hash_equals_manifest_hash(repo, rows, contract):
    repo.commit("certified", data={"users": rows}, contracts={"users": contract})
    snap = repo.snapshot("users")
    assert snap.manifest is not None
    assert snap.manifest.dataset.hash_sha256 == snap.data_hash
    assert snap.contract["fingerprint"] == contract.fingerprint
    snap.manifest.verify(repo.read("users"))


def test_contract_violation_blocks_commit(repo, rows, contract):
    bad = [*rows, {"user_id": "u9", "session_count": -5, "churn_probability": 0.1}]
    with pytest.raises(ContractViolationError):
        repo.commit("bad", data={"users": bad}, contracts={"users": contract})
    assert repo.head_commit_id() is None


def test_staging_flow(repo, rows):
    repo.stage("users", rows)
    assert list(repo.status()) == ["users"]
    c1 = repo.commit("staged")
    assert repo.status() == {}
    repo.stage("events", [{"e": 1}])
    repo.stage_removal("users")
    c2 = repo.commit("swap")
    assert repo.datasets() == ["events"]
    assert repo.datasets(c1.id) == ["users"]
    assert c2.parent == c1.id


def test_history_and_revisions(repo):
    ids = [repo.commit(f"c{i}", data={"t": [{"v": i}]}).id for i in range(4)]
    assert [c.id for c in repo.log()] == ids[::-1]
    assert repo.resolve("HEAD~1") == ids[2]
    assert repo.resolve("main~3") == ids[0]
    assert repo.resolve("HEAD^^") == ids[1]
    assert repo.resolve(ids[1][:10]) == ids[1]
    assert repo.read("t", "HEAD~2") == [{"v": 1}]
    with pytest.raises(RefNotFoundError):
        repo.resolve("HEAD~10")
    with pytest.raises(RefNotFoundError):
        repo.resolve("nope")
    assert repo.is_ancestor(ids[0], ids[3])
    assert not repo.is_ancestor(ids[3], ids[0])


def test_branches_isolate_experiments(repo, rows):
    base = repo.commit("prod", data={"users": rows})
    repo.branch("exp_feature_v2", checkout=True)
    assert repo.current_branch() == "exp_feature_v2"
    changed = [dict(r, session_count=r["session_count"] * 10) for r in rows]
    exp = repo.commit("experiment", data={"users": changed})
    assert repo.branches() == {"main": base.id, "exp_feature_v2": exp.id}
    assert repo.read("users", "main") == rows
    repo.checkout("main")
    assert repo.read("users") == rows
    with pytest.raises(RefExistsError):
        repo.branch("exp_feature_v2")
    with pytest.raises(ValueError):
        repo.branch("../escape")
    repo.branch("exp/nested")
    with pytest.raises(RefExistsError):
        repo.branch("exp")


def test_checkout_refuses_with_staged_changes(repo, rows):
    repo.commit("c", data={"users": rows})
    repo.branch("other")
    repo.stage("x", [{"a": 1}])
    with pytest.raises(DirtyStateError):
        repo.checkout("other")
    repo.checkout("other", force=True)
    assert repo.status() == {}


def test_detached_head(repo):
    c1 = repo.commit("one", data={"t": [{"v": 1}]})
    repo.commit("two", data={"t": [{"v": 2}]})
    repo.checkout(c1.id)
    assert repo.current_branch() is None
    assert repo.read("t") == [{"v": 1}]


def test_structural_and_statistical_diff(repo):
    before = [{"id": i, "x": float(i % 10)} for i in range(100)]
    after = [{"id": i, "x": float(i % 10) + 50.0, "new_col": "a"} for i in range(120)]
    repo.commit("v1", data={"d": before, "gone": [{"a": 1}]})
    repo.stage("d", after)
    repo.stage_removal("gone")
    repo.stage("added", [{"z": 1}])
    repo.commit("v2")

    diff = repo.diff("HEAD~1", "HEAD")
    assert {k: v.status for k, v in diff.datasets.items()} == {
        "added": "added",
        "d": "modified",
        "gone": "removed",
    }
    d = diff.datasets["d"]
    assert d.row_count_delta == 20
    assert [str(c) for c in d.schema_changes] == ["added column 'new_col'"]
    drift = {c.field: c for c in d.drift}
    assert drift["x"].mean_delta == pytest.approx(50.0)
    assert drift["x"].mean_shift_sigmas > 3
    assert any("mean shifted" in a for a in diff.alerts())
    assert "modified d" in diff.summary()


def test_rollback_moves_pointer_and_is_audited(repo):
    good = repo.commit("good", data={"t": [{"v": 1}]})
    bad = repo.commit("bad", data={"t": [{"v": -1}]})
    target = repo.rollback("HEAD~1", reason="anomaly detected")
    assert target == good.id
    assert repo.read("t") == [{"v": 1}]
    assert repo.has_object(bad.id)  # history is never destroyed
    log = repo.reflog("main")
    assert [e["action"].split(":")[0] for e in log] == ["commit", "commit", "rollback"]
    assert "anomaly detected" in log[-1]["action"]
    repo.rollback(bad.id)  # roll forward again
    assert repo.read("t") == [{"v": -1}]


def test_object_corruption_is_detected(repo, rows):
    repo.commit("c", data={"users": rows})
    data_id = repo.snapshot("users").data_hash
    path = repo._object_path(data_id)
    path.write_bytes(zlib.compress(b"data\0" + b'{"user_id":"evil"}\n'))
    with pytest.raises(ObjectIntegrityError):
        repo.read("users")
    assert repo.verify() == [data_id]


def test_concurrent_commits_are_serialized(repo):
    errors: list[BaseException] = []

    def worker(i: int) -> None:
        try:
            Repository.open(repo.root).commit(f"w{i}", data={f"d{i}": [{"i": i}]})
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    history = repo.log()
    assert len(history) == 16
    assert len(repo.datasets()) == 16  # every commit saw its predecessor's tree
    assert len(repo.reflog("main")) == 16


def test_module_level_api(tmp_path, rows, contract):
    dk.init(tmp_path)
    dk.commit("ingest", data={"users": rows}, contracts={"users": contract})
    dk.branch("exp_feature_v2", checkout=True)
    dk.commit("tweak", data={"users": rows[:2]})
    assert dk.diff("main", "exp_feature_v2").datasets["users"].row_count_delta == -1
    dk.checkout("main")
    assert len(dk.log()) == 1
    assert dk.read("users") == rows
    assert json.loads(json.dumps(dk.repo().snapshot("users").manifest.to_dict()))


def _commit_in_subprocess(root: str, i: int) -> None:
    Repository.open(root).commit(f"p{i}", data={f"p{i}": [{"i": i}]})


def test_concurrent_commits_across_processes(repo):
    import multiprocessing as mp

    ctx = mp.get_context("spawn")
    procs = [ctx.Process(target=_commit_in_subprocess, args=(str(repo.root), i)) for i in range(6)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=60)
    assert all(p.exitcode == 0 for p in procs)
    assert len(repo.log()) == 6
    assert len(repo.datasets()) == 6
    assert not (repo.dir / "lock").exists()


def test_schema_is_inherited_when_rows_still_conform(repo, rows, contract):
    repo.commit("certified", data={"users": rows}, contracts={"users": contract})
    repo.commit("uncertified update", data={"users": rows[:2]})
    snap = repo.snapshot("users")
    assert snap.schema == contract.schema
    assert snap.contract is None and snap.manifest is None  # certification is not inherited
    assert repo.diff().datasets["users"].schema_changes == ()

    repo.commit("breaking", data={"users": [{"user_id": "u1", "session_count": "many"}]})
    changes = {c.field: c.kind for c in repo.diff().datasets["users"].schema_changes}
    assert changes == {"churn_probability": "removed", "session_count": "type_changed"}


def test_stored_objects_round_trip_canonical_encoding(repo, contract, rows):
    """Objects are written canonically ($-escaping, tagged floats) and must read back identically."""
    import math

    commit = repo.commit(
        "meta",
        data={"users": rows},
        contracts={"users": contract},
        metadata={"$ref": "x", "score": math.inf, "nested": {"$$y": 1}},
    )
    stored = repo.get_commit(commit.id)
    assert stored.metadata["$ref"] == "x" and stored.metadata["nested"] == {"$$y": 1}
    assert math.isinf(stored.metadata["score"])
    snap = repo.snapshot("users")
    assert snap.manifest is not None and snap.manifest.to_dict()["$schema"].startswith("https://")
    assert snap.manifest is not None
    snap.manifest.verify(repo.read("users"))
