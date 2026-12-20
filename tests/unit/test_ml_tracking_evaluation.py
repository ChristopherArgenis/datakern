from __future__ import annotations

import itertools
import math
import random
import time

import pytest

import datakern as dk
from datakern import ml
from datakern.ml import evaluation as ev
from datakern.ml.tracking import COMPLETED, FAILED, RunRecord, best_run

sci = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])
ana = dk.Principal("bob", [dk.Role.DATA_ANALYST])


@pytest.fixture
def lab(repo, churn_rows):
    repo.commit("customers", data={"customers": churn_rows(400, seed=2)})
    ws = dk.DataScientistWorkspace(repo, sci)
    ws.experiment("churn")
    return ws


# --------------------------------------------------------------------------- #
# Tracking
# --------------------------------------------------------------------------- #
def test_run_records_params_metrics_inputs_and_environment(lab, repo):
    with lab.start_run("churn", params={"lr": 0.1, "layers": [8, 4]}, packages=["pytest"], seed=7) as run:
        rows = run.use_dataset("customers")
        run.log_metric("loss", 0.9)
        run.log_metric("loss", 0.5)
        run.log_metric("auc", 0.8, step=10)
        run.log_param("lr", 0.1)  # same value: fine
        with pytest.raises(dk.ModelError, match="immutable"):
            run.log_param("lr", 0.2)
        with pytest.raises(dk.ModelError, match="finite"):
            run.log_metric("loss", math.nan)
        with pytest.raises(dk.ModelError, match="not after"):
            run.log_metric("auc", 0.9, step=10)
        digest = run.log_artifact("weights", {"w": [1.0, 2.0]})
    assert len(rows) == 400
    record = lab.run("churn", run.run_id)
    assert record.status == COMPLETED and record.author == "cy" and record.seed == 7
    assert record.params == {"layers": [8, 4], "lr": 0.1}
    assert record.history == {"loss": [[0, 0.9], [1, 0.5]], "auc": [[10, 0.8]]}
    assert record.metrics == {"loss": 0.5, "auc": 0.8}
    assert record.inputs == [{"dataset": "customers", "snapshot": repo.snapshot("customers").id}]
    env = record.environment
    assert env["packages"]["pytest"] and env["python"] and env["datakern"] == dk.__version__
    assert lab.artifact("churn", run.run_id, "weights") == b'{"w":[1.0,2.0]}'
    assert record.artifacts == {"weights": digest}
    commit = repo.get_commit("exp/churn")
    assert commit.metadata["run"]["run_id"] == run.run_id
    with pytest.raises(dk.ModelError, match="closed"):
        run.log_metric("late", 1.0)


def test_failed_runs_are_recorded_and_the_error_propagates(lab):
    with pytest.raises(ZeroDivisionError), lab.start_run("churn", params={"lr": 1}) as run:
        run.log_metric("loss", 1.0)
        _ = 1 / 0
    record = lab.run("churn", run.run_id)
    assert record.status == FAILED and "ZeroDivisionError" in record.error
    assert record.metrics == {"loss": 1.0}


def test_runs_never_land_on_protected_branches(repo, churn_rows):
    repo.commit("customers", data={"customers": churn_rows(10)})
    ws = dk.DataScientistWorkspace(repo, sci)
    with pytest.raises(dk.PermissionDeniedError, match="experiment branch"):
        ws.start_run("churn")
    with pytest.raises(dk.PermissionDeniedError):
        dk.DataScientistWorkspace(repo, ana).start_run("churn")  # analysts lack model:train


def test_run_commits_to_the_branch_it_started_on(lab, repo):
    run = lab.start_run("churn", params={"lr": 1})
    with run:
        lab.experiment("other")  # HEAD moves to exp/other mid-run
        run.log_metric("auc", 0.7)
    assert "runs.churn" in repo.datasets("exp/churn")
    assert "runs.churn" not in repo.datasets("exp/other")


def test_feature_snapshot_inputs(lab, repo):
    fs = dk.FeatureSet(
        name="cust", version="1.0.0", source="customers", entity="customer_id",
        features={"tenure": dk.col("tenure"), "tickets": dk.col("tickets")}, label=dk.col("churned"),
    )  # fmt: skip
    _, snap = lab.snapshot_features(fs, split=dk.hash_split({"train": 0.8, "test": 0.2}, seed=1))
    with lab.start_run("churn") as run:
        train = run.use_features(snap, "train")
    (entry,) = lab.run("churn", run.run_id).inputs
    assert entry["features"] == "cust" and entry["partition"] == "train"
    assert entry["data_hash"] == snap.metadata["partitions"]["train"]["data_hash"]
    assert entry["source"]["snapshot"] == repo.snapshot("customers").id
    assert len(train) == snap.metadata["partitions"]["train"]["rows"]


def test_sweep_keeps_going_after_a_failure_and_picks_the_best(lab):
    def train(run):
        if run.params["lr"] < 0:
            raise ValueError("diverged")
        return {"auc": 1 - abs(run.params["lr"] - 0.3) - 0.01 * run.params["epochs"] / 100}

    configs = ml.grid({"lr": [0.1, 0.3, -1.0], "epochs": [100, 200]})
    assert len(configs) == 6 and configs[0] == {"epochs": 100, "lr": 0.1}
    result = lab.sweep("churn", train, configs, objective="auc")
    assert [r.status for r in result.runs].count(FAILED) == 2
    assert result.best.params == {"epochs": 100, "lr": 0.3}
    assert result.table()[0]["run_id"] == result.best.run_id
    assert {r.tags["sweep"] for r in result.runs} == {result.runs[0].tags["sweep"]}
    assert [r.seed for r in result.runs] == list(range(6))
    assert all(r.code and r.code["qualname"].endswith("train") for r in result.runs)
    assert lab.best_run("churn", "auc").run_id == result.best.run_id
    assert len(lab.runs("churn")) == 6
    with pytest.raises(dk.PermissionDeniedError):
        dk.DataScientistWorkspace(lab.repo, ana).sweep("churn", train, configs, objective="auc")


def test_a_run_that_cannot_be_committed_stops_the_sweep(lab, monkeypatch):
    def broken(*_a, **_k):
        raise OSError("disk full")

    monkeypatch.setattr(lab, "_commit_run", broken)
    with pytest.raises(OSError, match="disk full"):
        lab.sweep("churn", lambda run: {"auc": 0.5}, [{"lr": 0.1}], objective="auc")


def test_run_rng_is_one_reproducible_stream(lab):
    with lab.start_run("churn", seed=7) as run:
        draws = [run.rng().random() for _ in range(3)]
    assert run.rng() is run.rng() and len(set(draws)) == 3
    import random

    expected = random.Random(7)
    assert draws == [expected.random() for _ in range(3)]


def test_search_spaces_are_deterministic():
    space = {"lr": ml.LogUniform(1e-4, 1e-1), "depth": ml.IntUniform(2, 6), "act": ["relu", "tanh"]}
    a, b = ml.random_search(space, 20, seed=3), ml.random_search(space, 20, seed=3)
    assert a == b != ml.random_search(space, 20, seed=4)
    assert all(1e-4 <= p["lr"] <= 1e-1 and 2 <= p["depth"] <= 6 and p["act"] in ("relu", "tanh") for p in a)
    with pytest.raises(dk.ModelError):
        ml.grid({"lr": []})
    with pytest.raises(dk.ModelError):
        ml.LogUniform(0, 1)


def test_best_run_ties_go_to_the_earliest():
    runs = [
        RunRecord(f"r{i}", "e", COMPLETED, metrics={"auc": v}, started_at=t)
        for i, (v, t) in enumerate([(0.9, 3.0), (0.9, 1.0), (0.5, 0.0)])
    ]
    assert best_run(runs, "auc").run_id == "r1"
    assert best_run(runs, "auc", "min").run_id == "r2"


def test_params_must_be_json_data(lab):
    with pytest.raises(dk.ModelError, match="JSON"):
        lab.start_run("churn", params={"fn": print})
    with pytest.raises(dk.ModelError, match="invalid experiment"):
        lab.start_run("../etc")


# --------------------------------------------------------------------------- #
# Statistics
# --------------------------------------------------------------------------- #
def test_psi_and_ks_separate_shifted_samples():
    rng = random.Random(1)
    a = [rng.gauss(0, 1) for _ in range(3000)]
    b = [rng.gauss(0, 1) for _ in range(3000)]
    c = [rng.gauss(0.6, 1) for _ in range(3000)]
    assert ev.psi(a, b) < 0.02 < 0.25 < ev.psi(a, c)
    d_same, p_same = ev.ks_2samp(a, b)
    d_shift, p_shift = ev.ks_2samp(a, c)
    assert p_same > 0.01 and p_shift < 1e-20 and d_shift > d_same
    assert ev.ks_2samp([1, 2, 3], [1, 2, 3]) == (0.0, 1.0)
    assert ev.ks_2samp([1, 2, 3], [10, 11, 12])[0] == 1.0
    cats = list("aab") * 200
    assert ev.psi(cats, cats) == 0.0
    assert ev.psi(cats, list("abz") * 200) > 0.5  # unseen categories and nulls are buckets too
    assert ev.psi([1, None], [None, None]) > 0


def test_roc_auc_matches_pairwise_definition():
    rng = random.Random(4)
    y = [rng.random() < 0.4 for _ in range(200)]
    s = [round(rng.random(), 1) for _ in range(200)]  # many ties
    pos = [si for si, yi in zip(s, y, strict=True) if yi]
    neg = [si for si, yi in zip(s, y, strict=True) if not yi]
    brute = sum((p > n) + 0.5 * (p == n) for p, n in itertools.product(pos, neg)) / (len(pos) * len(neg))
    assert ev.roc_auc(y, s) == pytest.approx(brute)
    with pytest.raises(dk.ModelError, match="both classes"):
        ev.roc_auc([True, True], [0.1, 0.2])


def test_classification_and_regression_metrics():
    y, s = [True, False, True, False], [0.9, 0.6, 0.4, 0.1]
    assert ml.score("accuracy", y, s) == 0.5
    assert ml.score("precision", y, s) == 0.5 and ml.score("recall", y, s) == 0.5
    assert ml.score("f1", y, s) == 0.5
    assert ml.score("brier", y, s) == pytest.approx((0.01 + 0.36 + 0.36 + 0.01) / 4)
    assert ml.score("mae", [1, 2, 3], [2, 2, 2]) == pytest.approx(2 / 3)
    assert ml.score("rmse", [0, 0], [3, 4]) == pytest.approx(math.sqrt(12.5))
    assert ml.score("r2", [1, 2, 3], [1, 2, 3]) == 1.0
    with pytest.raises(dk.ModelError, match="unknown metric"):
        ml.score("vibes", y, s)


def test_two_proportion_and_welch_tests():
    z, p = ev.two_proportion_ztest(100, 1000, 150, 1000)
    assert z > 3 and p < 0.001
    assert ev.two_proportion_ztest(150, 1000, 100, 1000)[1] > 0.99
    assert ev.welch_test([1, 2, 3, 4], [1, 2, 3, 4])[1] == pytest.approx(0.5)


def test_bootstrap_difference_is_centered_for_identical_models():
    rng = random.Random(0)
    y = [rng.random() < 0.5 for _ in range(300)]
    s = [rng.random() for _ in range(300)]
    diff, low, high = ev.bootstrap_difference("roc_auc", y, s, s)
    assert diff == 0 and low == 0 and high == 0
    better = [0.9 if t else 0.1 for t in y]
    diff, low, high = ev.bootstrap_difference("log_loss", y, better, s)
    assert diff > 0 and low > 0  # sign flipped: lower log loss is better


def test_page_hinkley_detects_a_mean_shift_quickly_and_quietly():
    rng = random.Random(5)
    detector = ev.PageHinkley(threshold=10)
    stream = [float(rng.random() < 0.1) for _ in range(2000)] + [
        float(rng.random() < 0.5) for _ in range(300)
    ]
    alarms = [i for i, x in enumerate(stream) if detector.update(x)]
    assert alarms and 2000 <= alarms[0] < 2100
    assert all(a >= 2000 for a in alarms)


# --------------------------------------------------------------------------- #
# Validation gate
# --------------------------------------------------------------------------- #
class Sleepy:
    fingerprint = "sleepy"

    def predict(self, rows):
        time.sleep(0.004)
        return [{"score": 0.5} for _ in rows]


def test_suite_blocks_degradation_drift_and_slowness(churn_package, churn_rows):
    holdout = churn_rows(400, seed=9)
    champion = churn_package("1.0.0")
    baseline = churn_package("2.0.0", model=ml.MajorityClassifier().fit(churn_package.train, "churned"))
    suite = ml.ValidationSuite(
        "churned",
        [
            ml.MetricFloor("roc_auc", min=0.75),
            ml.NoDegradation("roc_auc", tolerance=0.01),
            ml.DataDrift(["tenure", "tickets"], psi_max=0.2),
            ml.ConceptDrift(alpha=0.01),
        ],
    )
    ok = suite.run(champion, holdout, champion=champion, reference=churn_package.train,
                   current=churn_rows(400, seed=10))  # fmt: skip
    assert ok.passed and ok.subject == champion.fingerprint, ok.summary()
    no_deg = next(r for r in ok.results if r.name == "no_degradation_roc_auc")
    assert no_deg.value == 0 and not no_deg.details["significant"]

    bad = suite.run(baseline, holdout, champion=champion, reference=churn_package.train,
                    current=churn_rows(400, seed=11, shift=4, flip=0.5))  # fmt: skip
    failed = {r.name for r in bad.failures}
    assert failed == {"roc_auc_bound", "no_degradation_roc_auc", "data_drift"}, bad.summary()
    assert bad.results[2].details["drifted"] == ["tickets"]
    with pytest.raises(dk.ModelValidationError, match="validation failed") as info:
        bad.raise_for_failures()
    assert info.value.report is bad

    concept = ml.ValidationSuite("churned", [ml.ConceptDrift(alpha=0.01)])
    flipped = concept.run(champion, holdout, current=churn_rows(400, seed=12, flip=0.6))
    assert not flipped.passed and flipped.results[0].details["effect"] > 0.1

    slow = ml.ValidationSuite("churned", [ml.LatencyBudget(p95_ms=2, samples=20, warmup=2)]).run(
        Sleepy(), holdout
    )
    assert not slow.passed and slow.results[0].details["p95_ms"] >= 4


def test_skipped_checks_and_report_round_trip(churn_package, churn_rows):
    pkg = churn_package()
    suite = ml.ValidationSuite(
        "churned", [ml.NoDegradation("roc_auc"), ml.DataDrift(["tenure"]), ml.ConceptDrift()]
    )
    report = suite.run(pkg, churn_rows(100, seed=3))
    assert report.passed and all(r.skipped for r in report.results)
    again = ml.ValidationReport.from_dict(report.to_dict())
    assert again.fingerprint == report.fingerprint
    forged = report.to_dict() | {"passed": False}
    with pytest.raises(dk.ModelError, match="inconsistent"):
        ml.ValidationReport.from_dict(forged)
    with pytest.raises(dk.ModelError, match="label"):
        suite.run(pkg, [{"customer_id": "x", "tenure": 1, "tickets": 1}], champion=pkg)


def test_concept_drift_treats_0_1_integer_labels_as_classification(churn_package, churn_rows):
    pkg = churn_package()

    def as_int(rows):
        return [{**r, "churned": int(r["churned"])} for r in rows]

    suite = ml.ValidationSuite("churned", [ml.ConceptDrift()])
    for holdout, current in [
        (churn_rows(300, seed=3), churn_rows(300, seed=9, flip=0.4)),
        (as_int(churn_rows(300, seed=3)), as_int(churn_rows(300, seed=9, flip=0.4))),
    ]:
        result = suite.run(pkg, holdout, current=current).results[0]
        assert result.details["test"] == "two_proportion_z" and not result.passed
