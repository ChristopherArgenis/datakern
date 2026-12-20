"""Concurrency stress on the Git-like state engine (spec section 6).

Thousands of simultaneous requests from threads and processes, plus processes
killed with SIGKILL in the middle of commits: history must stay linear and
complete, no update may be lost, every object must verify, and a crashed
writer must never leave the repository locked.
"""

from __future__ import annotations

import itertools
import multiprocessing as mp
import os
import random
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from datakern import Repository

pytestmark = pytest.mark.adversary


def _assert_consistent(repo: Repository, expected_datasets: set[str], expected_commits: int) -> None:
    log = repo.log("main")
    assert len(log) == expected_commits
    # Linear history: every commit has exactly the previous one as parent.
    for child, parent in itertools.pairwise(log):
        assert child.parents == (parent.id,)
    assert set(repo.datasets("main")) == expected_datasets
    assert repo.verify() == []
    assert not (repo.dir / "lock").exists()
    reflog_commits = [e for e in repo.reflog("main") if str(e.get("action", "")).startswith("commit")]
    assert len(reflog_commits) == expected_commits


def test_thousands_of_concurrent_thread_requests(tmp_path):
    repo = Repository.init(tmp_path)
    repo.commit("seed", data={"seed": [{"i": 0}]})
    rng = random.Random(7)
    ops = [
        "write" if rng.random() < 0.25 else rng.choice(["log", "read", "resolve", "datasets"])
        for _ in range(2000)
    ]
    errors: list[BaseException] = []

    def work(i: int, op: str) -> None:
        try:
            if op == "write":
                repo.commit(f"write {i}", data={f"ds_{i}": [{"i": i, "v": i * 0.5}]})
            elif op == "log":
                repo.log(limit=5)
            elif op == "read":
                assert repo.read("seed") == [{"i": 0}]
            elif op == "resolve":
                repo.resolve("main")
            else:
                repo.datasets()
        except BaseException as exc:  # collected and asserted below
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=64) as pool:
        list(pool.map(work, range(len(ops)), ops))
    assert errors == []
    writes = {f"ds_{i}" for i, op in enumerate(ops) if op == "write"}
    _assert_consistent(repo, writes | {"seed"}, len(writes) + 1)


# --------------------------------------------------------------------------- #
# Several processes (separate Repository objects, separate interpreters)
# --------------------------------------------------------------------------- #
def _committer(root: str, worker: int, n: int) -> None:
    repo = Repository(root, lock_timeout=60)
    for j in range(n):
        repo.commit(f"w{worker}-{j}", data={f"p{worker}_{j}": [{"w": worker, "j": j}]})
        repo.audit({"principal": f"w{worker}", "action": "commit", "n": j})


def test_multiprocess_commits_are_atomic(tmp_path):
    Repository.init(tmp_path).commit("seed", data={"seed": [{"i": 0}]})
    ctx = mp.get_context("spawn")
    workers, per_worker = 6, 15
    procs = [ctx.Process(target=_committer, args=(str(tmp_path), w, per_worker)) for w in range(workers)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(120)
        assert p.exitcode == 0
    repo = Repository(tmp_path)
    expected = {f"p{w}_{j}" for w in range(workers) for j in range(per_worker)} | {"seed"}
    _assert_consistent(repo, expected, workers * per_worker + 1)
    audit = repo.audit_log(verify=True)  # interleaved appends keep one valid chain
    assert len(audit) == workers * per_worker


def _endless_committer(root: str, worker: int) -> None:
    repo = Repository(root, lock_timeout=60)
    j = 0
    while True:
        # Large-ish payloads widen the window in which the process can die mid-write.
        repo.commit(f"k{worker}-{j}", data={f"k{worker}_{j}": [{"j": j, "pad": "x" * 2000}] * 50})
        j += 1


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL semantics")
def test_sigkill_mid_commit_never_corrupts_or_deadlocks(tmp_path):
    Repository.init(tmp_path).commit("seed", data={"seed": [{"i": 0}]})
    ctx = mp.get_context("spawn")
    rng = random.Random(3)
    for _round in range(6):
        procs = [ctx.Process(target=_endless_committer, args=(str(tmp_path), w)) for w in range(3)]
        for p in procs:
            p.start()
        time.sleep(0.6 + rng.random() * 0.6)
        for p in procs:
            assert p.pid is not None
            os.kill(p.pid, signal.SIGKILL)
        for p in procs:
            p.join(10)
        # A dead holder must not keep the repository locked (5 min stale timeout before).
        repo = Repository(tmp_path, lock_timeout=5)
        started = time.monotonic()
        repo.commit(f"after kill {_round}", data={f"after_{_round}": [{"r": _round}]})
        assert time.monotonic() - started < 5
        assert repo.verify() == []  # killed writers leave at most temp files, never bad objects
        log = repo.log("main")
        for child, parent in itertools.pairwise(log):
            assert child.parents == (parent.id,)
        for name in repo.datasets("main"):
            repo.read(name)  # every committed dataset is fully readable
    killed_work = [c for c in Repository(tmp_path).log("main") if c.message.startswith("k")]
    assert len(killed_work) > 6  # the killed writers really were committing


def test_planted_colliding_object_is_detected_and_repaired(tmp_path):
    """Simulated hash collision: a different payload stored under another content's address."""
    repo = Repository.init(tmp_path)
    good = repo.commit("good", data={"a": [{"v": 1}]})
    snap_id = repo.get_commit(good.id).tree["a"]
    other = repo.commit("other", data={"b": [{"v": 2}]})
    victim = repo._object_path(repo.get_commit(other.id).tree["b"])
    target = repo._object_path(snap_id)
    target.write_bytes(victim.read_bytes())  # address of A now holds B's bytes
    assert snap_id in repo.verify()
    from datakern.core.exceptions import ObjectIntegrityError

    with pytest.raises(ObjectIntegrityError):
        repo.read("a", good.id)
    # Re-materializing the genuine content repairs the planted object instead of trusting it.
    repo.commit("re-ingest", data={"a": [{"v": 1}], "b": [{"v": 3}]})
    assert repo.verify() == []
    assert repo.read("a", good.id) == [{"v": 1}]
