from __future__ import annotations

import asyncio
import io
import json
import pickle
import struct
import zipfile

import pytest

import datakern as dk
from datakern import ml
from datakern.cli import main as cli
from datakern.ml.models import resolve_model_class
from datakern.ml.registry import ARCHIVED, PRODUCTION, STAGING, package_dataset
from datakern.roles.tokens import generate_secret, issue_token
from datakern.telemetry.serializers import decode_frame
from datakern.telemetry.streaming import KIND_EVENT, TelemetryStream

sci = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])
adm = dk.Principal("root", [dk.Role.PLATFORM_ADMIN])
ana = dk.Principal("bob", [dk.Role.DATA_ANALYST])
eng = dk.Principal("ada", [dk.Role.DATA_ENGINEER])

REQUEST = [
    {"customer_id": "c1", "tenure": 3, "tickets": 6},
    {"customer_id": "c2", "tenure": 50, "tickets": 0},
]


class Doubler:
    """A user model living outside datakern (needs an explicit allowlist entry)."""

    def __init__(self, k: float = 2.0) -> None:
        self.k = k

    def predict(self, rows):
        return [
            {"score": min(1.0, r["tickets"] / 10 * self.k / 2), "score_label": r["tickets"] > 5} for r in rows
        ]

    def to_state(self):
        return {"k": self.k}

    @classmethod
    def from_state(cls, state):
        return cls(state["k"])


class Overconfident:
    """Breaks the output contract: scores above 1."""

    def predict(self, rows):
        return [{"score": 1.5, "score_label": True} for _ in rows]

    def to_state(self):
        return {}

    @classmethod
    def from_state(cls, state):
        return cls()


class Unpicklable:
    def predict(self, rows):
        return [{"score": 0.5, "score_label": False} for _ in rows]


class Lazy(Doubler):
    """Returns a generator of rows."""

    def predict(self, rows):
        return (o for o in super().predict(rows))


class Scalar(Doubler):
    """Returns bare numbers instead of rows."""

    def predict(self, rows):
        return [0.5 for _ in rows]


class Repickled:
    """Pickles to different bytes every time, as a set does under hash randomization."""

    pickles = 0

    def predict(self, rows):
        return [{"score": 0.5, "score_label": False} for _ in rows]

    def __getstate__(self):
        type(self).pickles += 1
        return {"n": type(self).pickles}


def _forge(pkg, **changes: bytes) -> bytes:
    """A package whose files are changed *and* whose hashes and fingerprint are recomputed."""
    import hashlib

    from datakern._canonical import fingerprint

    files = {k: v for k, v in pkg._files.items() if k != "datakern-package.json"}
    files.update(changes)
    hashes = {k: hashlib.sha256(v).hexdigest() for k, v in sorted(files.items())}
    header = {"format": ml.packaging.FORMAT, "name": pkg.name, "version": pkg.version, "flavor": pkg.flavor}
    manifest = {**header, "files": hashes, "fingerprint": fingerprint({**header, "files": hashes})}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in {**files, "datakern-package.json": json.dumps(manifest).encode()}.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _rezip(data: bytes, edit) -> bytes:
    """Rewrite a package archive, letting ``edit(name, content)`` change file contents."""
    src = zipfile.ZipFile(io.BytesIO(data))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as out:
        for info in src.infolist():
            out.writestr(info, edit(info.filename, src.read(info.filename)))
    return buf.getvalue()


# --------------------------------------------------------------------------- #
# Packaging
# --------------------------------------------------------------------------- #
def test_package_is_deterministic_and_round_trips(churn_package, tmp_path):
    pkg = churn_package()
    again = churn_package()
    assert pkg.to_bytes() == again.to_bytes() and pkg.fingerprint == again.fingerprint
    loaded = ml.ModelPackage.load(pkg.save(tmp_path / "churn.dkpkg"))
    assert loaded.fingerprint == pkg.fingerprint and loaded.to_bytes() == pkg.to_bytes()
    assert loaded.predict(REQUEST) == pkg.predict(REQUEST)
    out = pkg.predict(REQUEST)
    assert [r["customer_id"] for r in out] == ["c1", "c2"]
    assert out[0]["score"] > 0.5 > out[1]["score"] and out[0]["score_label"]
    assert pkg.describe()["environment"]["python"]
    assert pkg.check_environment() == []


def test_contracts_guard_both_sides(churn_package, churn_contracts):
    pkg = churn_package()
    with pytest.raises(dk.ContractViolationError):
        pkg.predict([{"customer_id": "x", "tenure": -1, "tickets": 1}])
    with pytest.raises(dk.ContractViolationError):
        pkg.predict(
            [{"customer_id": "x", "tenure": 1, "tickets": 1, "churned": True}]
        )  # strict: no label leak
    with pytest.raises(dk.ContractViolationError):
        pkg.predict([{"customer_id": "x", "tenure": 1}])  # missing feature
    wild = ml.ModelPackage.build(
        "churn", "9.0.0", Overconfident(), churn_contracts("9.0.0"), passthrough=["customer_id"]
    )
    with pytest.raises(dk.ContractViolationError, match="cnt_churn_out"):
        wild.predict(REQUEST)
    with pytest.raises(dk.ModelError, match="contract is for"):
        ml.ModelPackage.build("churn", "1.0.0", Doubler(), churn_contracts("2.0.0"))


def test_input_transformations_are_serialized_expressions(churn_contracts, churn_rows):
    train = [
        {**r, "tenure_years": r["tenure"] / 12, "ticket_rate": r["tickets"] / (r["tenure"] + 1)}
        for r in churn_rows(300)
    ]
    model = ml.LogisticRegression(["tenure_years", "ticket_rate"], epochs=50).fit(train, "churned")
    transform = {
        "tenure_years": dk.col("tenure") / 12,
        "ticket_rate": dk.col("tickets") / (dk.col("tenure") + 1),
    }
    pkg = ml.ModelPackage.build("churn", "1.0.0", model, churn_contracts(), transform=transform,
                                passthrough=["customer_id"])  # fmt: skip
    loaded = ml.ModelPackage.from_bytes(pkg.to_bytes())
    assert loaded.features(REQUEST)[0] == {"tenure_years": 0.25, "ticket_rate": 1.5}
    assert loaded.predict(REQUEST) == pkg.predict(REQUEST)
    with pytest.raises(dk.ModelError, match="row-level"):
        ml.ModelPackage.build(
            "churn", "1.0.0", model, churn_contracts(), transform={"m": dk.col("tenure").mean()}
        )
    with pytest.raises(dk.ModelError, match="not in the input contract"):
        ml.ModelPackage.build(
            "churn", "1.0.0", model, churn_contracts(), transform={"m": dk.col("income") * 2}
        )


def test_tampering_is_detected(churn_package):
    data = churn_package().to_bytes()
    bumped = _rezip(data, lambda n, c: c.replace(b'"bias":', b'"bias":1') if n == "model.json" else c)
    with pytest.raises(dk.PackageIntegrityError, match=r"model\.json does not match"):
        ml.ModelPackage.from_bytes(bumped)

    def forge(name, content):
        if name != "datakern-package.json":
            return content
        manifest = json.loads(content)
        manifest["files"]["model.json"] = "0" * 64
        return json.dumps(manifest).encode()

    with pytest.raises(dk.PackageIntegrityError, match="fingerprint"):
        ml.ModelPackage.from_bytes(_rezip(data, forge))
    with pytest.raises(dk.PackageIntegrityError, match="bad zip"):
        ml.ModelPackage.from_bytes(b"not a zip")
    extra = io.BytesIO(data)
    with zipfile.ZipFile(extra, "a") as zf:
        zf.writestr("evil.py", "import os")
    with pytest.raises(dk.PackageIntegrityError, match="do not match its manifest"):
        ml.ModelPackage.from_bytes(extra.getvalue())


def test_model_classes_resolve_only_through_the_allowlist(churn_contracts):
    pkg = ml.ModelPackage.build("churn", "1.0.0", Doubler(), churn_contracts(), passthrough=["customer_id"])
    with pytest.raises(dk.ModelError, match="allowlist"):
        ml.ModelPackage.from_bytes(pkg.to_bytes())
    loaded = ml.ModelPackage.from_bytes(pkg.to_bytes(), allowed_modules=[Doubler.__module__])
    assert loaded.predict(REQUEST) == pkg.predict(REQUEST)
    with pytest.raises(dk.ModelError, match="allowlist"):
        resolve_model_class({"module": "os", "qualname": "system"})
    with pytest.raises(dk.ModelError, match="not a class"):
        resolve_model_class({"module": "datakern.ml.models", "qualname": "train_test_split"})
    with pytest.raises(dk.ModelError, match="private"):
        resolve_model_class({"module": "datakern.ml.models", "qualname": "_solve"})


def test_pickle_flavor_is_opt_in(churn_contracts, monkeypatch):
    with pytest.raises(dk.ModelError, match="flavor='pickle'"):
        ml.ModelPackage.build("churn", "1.0.0", Unpicklable(), churn_contracts())
    pkg = ml.ModelPackage.build("churn", "1.0.0", Unpicklable(), churn_contracts(), flavor="pickle",
                                passthrough=["customer_id"])  # fmt: skip
    with pytest.raises(dk.PackageIntegrityError, match="allow_pickle"):
        ml.ModelPackage.from_bytes(pkg.to_bytes())
    assert ml.ModelPackage.from_bytes(pkg.to_bytes(), allow_pickle=True).predict(REQUEST)[0]["score"] == 0.5
    monkeypatch.setattr(pickle, "loads", lambda *_a, **_k: pytest.fail("verify_package must not unpickle"))
    assert ml.verify_package(pkg.to_bytes())["fingerprint"] == pkg.fingerprint


def test_a_pickle_that_re_pickles_differently_still_loads(churn_contracts):
    pkg = ml.ModelPackage.build("churn", "1.0.0", Repickled(), churn_contracts(), flavor="pickle",
                                passthrough=["customer_id"])  # fmt: skip
    data = pkg.to_bytes()
    loaded = ml.ModelPackage.from_bytes(data, allow_pickle=True)
    assert loaded.fingerprint == pkg.fingerprint and loaded.to_bytes() == data
    assert loaded.predict(REQUEST)[0]["score"] == 0.5


def test_well_hashed_but_malformed_content_is_an_integrity_error(churn_package):
    pkg = churn_package()
    assert ml.ModelPackage.from_bytes(_forge(pkg)).fingerprint  # the forger itself is sound
    for path, content in [
        ("transform.json", b'{"features": 5, "passthrough": []}'),
        ("contract.json", b"[]"),
        ("model.json", b'{"ref": {"module": "datakern.ml.models", "qualname": "LogisticRegression"}}'),
        ("lineage.json", b"not json"),
        ("metadata.json", b'{"b": 1,  "a": 2}'),  # valid JSON, but not what the package wrote
    ]:
        with pytest.raises(dk.PackageIntegrityError):
            ml.ModelPackage.from_bytes(_forge(pkg, **{path: content}))


def test_model_output_must_be_one_mapping_per_row(churn_contracts):
    lazy = ml.ModelPackage.build("churn", "1.0.0", Lazy(), churn_contracts(), passthrough=["customer_id"])
    assert len(lazy.predict(REQUEST)) == 2  # any iterable of rows is fine
    scalar = ml.ModelPackage.build("churn", "1.0.0", Scalar(), churn_contracts(), passthrough=["customer_id"])
    with pytest.raises(dk.ServingError, match="one mapping per row"):
        scalar.predict(REQUEST)


def test_environment_mismatch_is_reported(churn_package):
    pkg = churn_package()
    pkg.environment = {**pkg.environment, "python": "2.7.18", "packages": {"numpy": "0.0.1", "pytest": None}}
    problems = pkg.check_environment()
    assert any(p.startswith("python 2.7") for p in problems) and any("numpy" in p for p in problems)
    with pytest.raises(dk.ModelError, match="environment mismatch"):
        pkg.check_environment(strict=True)


def test_builtin_models_round_trip_and_fit():
    rows = [{"x": float(i), "z": float(i % 3), "y": 3.0 * i - 2.0 * (i % 3) + 1.0} for i in range(30)]
    lin = ml.LinearRegression(["x", "z"]).fit(rows, "y")
    assert lin.coef == pytest.approx([3.0, -2.0]) and lin.intercept == pytest.approx(1.0)
    clone = ml.LinearRegression.from_state(json.loads(json.dumps(lin.to_state())))
    assert clone.predict(rows[:3]) == lin.predict(rows[:3])
    with pytest.raises(dk.ModelError, match="collinear"):
        ml.LinearRegression(["x", "x2"]).fit([{"x": i, "x2": 2 * i, "y": i} for i in range(5)], "y")
    with pytest.raises(dk.ModelError, match="missing or null"):
        lin.predict([{"x": None, "z": 1}])
    logit = ml.LogisticRegression(["a"]).fit([{"a": 1, "t": True}, {"a": 2, "t": False}], "t")
    with pytest.raises(dk.ModelError, match="inconsistent"):
        ml.LogisticRegression.from_state({**logit.to_state(), "weights": [1, 2]})
    train, test = ml.train_test_split([{"i": i} for i in range(10)], 0.3, seed=1)
    assert len(train) == 7 and len(test) == 3 and {r["i"] for r in train + test} == set(range(10))


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #
@pytest.fixture
def staged(repo, churn_package, churn_rows):
    repo.commit("customers", data={"customers": churn_rows(300, seed=4)})
    scientist = dk.DataScientistWorkspace(repo, sci)
    scientist.experiment("churn")
    suite = ml.ValidationSuite("churned", [ml.MetricFloor("roc_auc", min=0.7)])
    holdout = churn_rows(200, seed=8)

    def stage(version, model=None):
        pkg = churn_package(version, model=model)
        report = scientist.validate_model(pkg, suite, holdout)
        scientist.register_model(pkg, report)
        return pkg

    stage.scientist, stage.suite, stage.holdout = scientist, suite, holdout
    return stage


def test_registration_requires_a_passing_report_for_that_package(staged, churn_package, repo):
    pkg = staged("1.0.0")
    registry = ml.ModelRegistry(repo, "exp/churn")
    entry = registry.entry("churn", "1.0.0")
    assert (
        entry["stage"] == STAGING
        and entry["registered_by"] == "cy"
        and entry["fingerprint"] == pkg.fingerprint
    )
    assert registry.load("churn").fingerprint == pkg.fingerprint
    scientist = staged.scientist
    other = churn_package("2.0.0")
    with pytest.raises(dk.ModelValidationError, match="not for package"):
        scientist.register_model(other, scientist.validate_model(pkg, staged.suite, staged.holdout))
    weak = churn_package("2.0.0", model=ml.MajorityClassifier().fit(churn_package.train, "churned"))
    with pytest.raises(dk.ModelValidationError, match="roc_auc_bound"):
        scientist.register_model(weak, scientist.validate_model(weak, staged.suite, staged.holdout))
    with pytest.raises(dk.ModelError, match="already registered"):
        staged("1.0.0")
    with pytest.raises(dk.ModelError, match="different package"):
        staged("1.0.0", model=ml.LogisticRegression(["tenure"]).fit(churn_package.train, "churned"))
    scientist.checkout("main")
    with pytest.raises(dk.PermissionDeniedError, match="experiment branch"):
        scientist.register_model(pkg, scientist.validate_model(pkg, staged.suite, staged.holdout))
    with pytest.raises(dk.PermissionDeniedError):
        dk.DataScientistWorkspace(repo, ana).register_model(pkg, None)  # analysts lack model:register_staging


def test_promotion_rollback_and_audit(staged, repo, churn_package):
    v1 = staged("1.0.0")
    v2 = staged(
        "2.0.0",
        model=ml.LogisticRegression(["tenure", "tickets"], epochs=60).fit(churn_package.train, "churned"),
    )
    with pytest.raises(dk.PermissionDeniedError):
        dk.PlatformAdminWorkspace(repo, sci).promote_model("churn", "1.0.0", source="exp/churn")
    admin = dk.PlatformAdminWorkspace(repo, adm)
    main_before = set(repo.datasets("main"))
    admin.promote_model("churn", "1.0.0", source="exp/churn", reason="first release")
    assert set(repo.datasets("main")) - main_before == {"models.registry", package_dataset("churn", "1.0.0")}
    assert "runs.churn" not in repo.datasets("main")  # only the model travels, not the experiment
    assert repo.current_branch() == "exp/churn"  # HEAD untouched
    commit = admin.promote_model("churn", "2.0.0", source="exp/churn", reason="better recall")
    assert commit.metadata["model_registry"]["previous"] == "1.0.0"
    main = ml.ModelRegistry(repo, "main")
    assert main.production("churn")["version"] == "2.0.0"
    assert main.entry("churn", "1.0.0")["stage"] == ARCHIVED
    loader = dk.DataAnalystWorkspace(repo, ana)
    assert loader.load_model("churn").fingerprint == v2.fingerprint
    with pytest.raises(dk.ModelError, match="already in production"):
        admin.promote_model("churn", "2.0.0", source="exp/churn")

    admin.rollback_model("churn", reason="latency regression")
    main = ml.ModelRegistry(repo, "main")
    assert main.production("churn")["version"] == "1.0.0"
    assert loader.load_model("churn").fingerprint == v1.fingerprint
    assert [e["stage"] for e in main.entry("churn", "2.0.0")["history"]] == [STAGING, PRODUCTION, ARCHIVED]
    with pytest.raises(dk.PermissionDeniedError):
        dk.PlatformAdminWorkspace(repo, sci).rollback_model("churn")
    admin.rollback_model("churn", to_version="2.0.0")
    assert ml.ModelRegistry(repo, "main").production("churn")["version"] == "2.0.0"
    actions = [e["action"] for e in admin.audit_log()]
    assert actions.count("promote_model") >= 2 and actions.count("rollback_model") >= 2


def test_repeated_rollbacks_walk_back_through_history(staged, repo, churn_package):
    for version, epochs in (("1.0.0", 150), ("2.0.0", 60), ("3.0.0", 40)):
        model = ml.LogisticRegression(["tenure", "tickets"], epochs=epochs).fit(
            churn_package.train, "churned"
        )
        staged(version, model=model)
    admin = dk.PlatformAdminWorkspace(repo, adm)
    for version in ("1.0.0", "2.0.0", "3.0.0"):
        admin.promote_model("churn", version, source="exp/churn")

    def live():
        return ml.ModelRegistry(repo, "main").production("churn")["version"]

    admin.rollback_model("churn")
    assert live() == "2.0.0"
    admin.rollback_model("churn")
    assert live() == "1.0.0"  # not back to 3.0.0, which was just rolled back
    with pytest.raises(dk.ModelError, match="no earlier production version"):
        admin.rollback_model("churn")
    admin.rollback_model("churn", to_version="3.0.0")  # explicit: allowed
    assert live() == "3.0.0"
    archived = ml.ModelRegistry(repo, "main").entry("churn", "2.0.0")["history"][-1]
    assert archived["stage"] == ARCHIVED and archived["rolled_back"] is True


def test_champion_and_candidate_with_different_inputs(staged, repo, churn_package, churn_contracts):
    staged("1.0.0")
    dk.PlatformAdminWorkspace(repo, adm).promote_model("churn", "1.0.0", source="exp/churn")
    base = churn_contracts("2.0.0")
    wider = dk.Contract.define(
        "cnt_churn_in",
        "2.0.0",
        [*(f.to_dict() for f in base.input.schema.fields), {"name": "plan", "type": "string"}],
    )
    rows = [{**r, "plan": "basic"} for r in churn_package.train]
    model = ml.LogisticRegression(["tenure", "tickets"]).fit(rows, "churned")
    candidate = ml.ModelPackage.build(
        "churn", "2.0.0", model, ml.InferenceContract("churn", "2.0.0", wider, base.output),
        passthrough=["customer_id"],
    )  # fmt: skip
    suite = ml.ValidationSuite("churned", [ml.NoDegradation("roc_auc")])
    holdout = [{**r, "plan": "basic"} for r in staged.holdout]
    report = staged.scientist.validate_model(candidate, suite, holdout)
    assert report.passed and not report.results[0].skipped  # the champion saw only its own columns


def test_validate_against_the_production_champion(staged, repo, churn_package):
    staged("1.0.0")
    dk.PlatformAdminWorkspace(repo, adm).promote_model("churn", "1.0.0", source="exp/churn")
    weak = churn_package("2.0.0", model=ml.MajorityClassifier().fit(churn_package.train, "churned"))
    suite = ml.ValidationSuite("churned", [ml.NoDegradation("roc_auc", tolerance=0.01)])
    report = staged.scientist.validate_model(weak, suite, staged.holdout)
    assert not report.passed and report.results[0].details["champion"] > 0.75


def test_registry_detects_a_swapped_package(staged, repo):
    staged("1.0.0")
    ds = package_dataset("churn", "1.0.0")
    row = repo.read(ds, "exp/churn")[0]
    other = ml.ModelPackage.from_bytes(row["package"])  # a valid package, but not the registered one
    other.metadata = {"note": "swapped"}
    other._files = other._serialize()
    repo.commit("swap", data={ds: [{**row, "package": other.to_bytes()}]}, include_staged=False)
    with pytest.raises(dk.PackageIntegrityError, match="does not match the registry"):
        ml.ModelRegistry(repo, "exp/churn").load("churn")
    with pytest.raises(dk.PackageIntegrityError):
        dk.PlatformAdminWorkspace(repo, adm).promote_model("churn", "1.0.0", source="exp/churn")


# --------------------------------------------------------------------------- #
# Serving
# --------------------------------------------------------------------------- #
def test_predictor_telemetry_and_online_drift(churn_package, churn_rows):
    stream = TelemetryStream("serving")
    sub = stream.subscribe()
    monitor = ml.DriftMonitor(churn_package.train, ["tenure", "tickets"], window=100, check_every=50)
    predictor = ml.Predictor(churn_package(), stream=stream, monitor=monitor)
    for row in churn_rows(200, seed=3):
        predictor.predict([{k: v for k, v in row.items() if k != "churned"}])
    assert predictor.counters["drift_alerts"] == 0
    shifted = [{k: v for k, v in r.items() if k != "churned"} for r in churn_rows(300, seed=4, shift=5)]
    for i in range(0, 300, 10):
        predictor.predict(shifted[i : i + 10])
    assert predictor.counters["drift_alerts"] == 1  # one alert per drifting feature, not per check
    assert "tickets" in monitor.drifting
    frames = [decode_frame(raw) for raw in sub.poll()]
    events = [json.loads(f.payload)["event"] for f in frames if f.kind == KIND_EVENT]
    assert events == ["model_loaded", "drift_alert"]
    preds = [f for f in frames if f.kind == ml.serving.KIND_PREDICTION]
    latency, n, value = struct.unpack(">fId", preds[0].payload)
    assert n == 1 and 0 <= value <= 1 and latency >= 0
    stats = predictor.stats()
    assert stats["requests"] == 230 and stats["rows"] == 500 and stats["p99_ms"] >= stats["p50_ms"]
    with pytest.raises(dk.ContractViolationError):
        predictor.predict([{"customer_id": "x"}])
    assert predictor.stats()["rejected"] == 1
    for _ in range(40):
        predictor.report_outcome(0.0)
    alerts = [predictor.report_outcome(1.0) for _ in range(80)]
    assert any(a and a["kind"] == "concept_drift" for a in alerts)
    columnar = {"customer_id": ["a", "b"], "tenure": [1, 2], "tickets": [0, 1]}
    seen = monitor.seen
    assert len(predictor.predict(columnar)) == 2 and monitor.seen == seen + 2  # monitor gets rows, not keys


def test_batch_scoring_commits_predictions_with_lineage(repo, churn_package, churn_rows):
    rows = [{k: v for k, v in r.items() if k != "churned"} for r in churn_rows(250, seed=6)]
    repo.commit("inputs", data={"to_score": rows})
    pkg = churn_package()
    out = list(ml.batch_predict(pkg, rows, chunk_size=64))
    assert [r["customer_id"] for r in out] == [r["customer_id"] for r in rows]
    assert out == list(
        ml.batch_predict(ml.Predictor(pkg), dk.LazyFrame.scan(repo, "to_score"), chunk_size=1000)
    )
    commit = dk.DataAnalystWorkspace(repo, ana).score_batch(pkg, "to_score")
    lineage = commit.metadata["predictions"]
    assert lineage["model"] == "churn@1.0.0" and lineage["fingerprint"] == pkg.fingerprint
    assert lineage["inputs"] == [{"dataset": "to_score", "snapshot": repo.snapshot("to_score", "HEAD~1").id}]
    assert repo.read("predictions.churn") == out


def test_http_serving(churn_package):
    secret = generate_secret()
    predictor = ml.Predictor(churn_package())
    server = ml.serve_models(predictor, secret=secret)
    url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        client = ml.ModelClient(url, token=issue_token(ana, secret, audience=ml.serving.SERVING_AUDIENCE))
        assert client.health() == {"status": "ok", "models": ["churn"]}
        assert client.predict("churn", REQUEST) == churn_package().predict(REQUEST)
        assert client.describe("churn")["stats"]["requests"] == 1
        assert client.models()[0]["fingerprint"] == predictor.package.fingerprint
        with pytest.raises(dk.ServingError, match=r"422.*below_min"):
            client.predict("churn", [{"customer_id": "x", "tenure": -5, "tickets": 1}])
        with pytest.raises(dk.ServingError, match="404"):
            client.predict("fraud", REQUEST)
        with pytest.raises(dk.ServingError, match="413"):
            client.predict("churn", [])
        with pytest.raises(dk.PermissionDeniedError, match="401"):
            ml.ModelClient(url, token="nope").predict("churn", REQUEST)
        wrong_audience = issue_token(ana, secret, audience="datakern-serverless")
        with pytest.raises(dk.PermissionDeniedError, match="401"):
            ml.ModelClient(url, token=wrong_audience).predict("churn", REQUEST)
        with pytest.raises(dk.ServingError, match="400"):
            client._call("POST", "/v1/models/churn:predict", {"rows": REQUEST})
    finally:
        server.shutdown()
    locked = dk.Policy({"data_analyst": ["data:read"], "platform_admin": ["*"]})
    server = ml.serve_models(predictor, secret=secret, policy=locked)
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        token = issue_token(ana, secret, audience=ml.serving.SERVING_AUDIENCE)
        with pytest.raises(dk.PermissionDeniedError, match="403"):
            ml.ModelClient(url, token=token).predict("churn", REQUEST)
    finally:
        server.shutdown()


def test_streaming_isolates_bad_events(churn_package):
    stream = TelemetryStream("stream")
    sub = stream.subscribe()
    scorer = ml.StreamScorer(ml.Predictor(churn_package(), stream=stream), micro_batch=4)
    events = [*REQUEST, {"customer_id": "bad", "tenure": -1, "tickets": 0}, *REQUEST]
    out = list(scorer.process(events))
    assert [r["customer_id"] for r in out] == ["c1", "c2", "c1", "c2"] and scorer.rejected == 1
    assert scorer.predictor.counters["rejected"] == 1  # the failed micro-batch is not counted twice
    kinds = [
        json.loads(decode_frame(f).payload)["event"] for f in sub.poll() if decode_frame(f).kind == KIND_EVENT
    ]
    assert kinds == ["model_loaded", "rejected"]

    async def scenario():
        inbox, outbox = asyncio.Queue(), asyncio.Queue()
        for e in [*REQUEST, *REQUEST, None]:
            await inbox.put(e)
        n = await ml.StreamScorer(ml.Predictor(churn_package()), micro_batch=3).run(inbox, outbox)
        return n, [outbox.get_nowait()["customer_id"] for _ in range(outbox.qsize())]

    assert asyncio.run(scenario()) == (4, ["c1", "c2", "c1", "c2"])


def test_inspect_model_cli(churn_package, tmp_path, capsys):
    path = churn_package().save(tmp_path / "churn.dkpkg")
    assert cli(["inspect-model", str(path), "--json"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["package"] == "churn@1.0.0" and info["input"] == ["customer_id", "tenure", "tickets"]
    path.write_bytes(_rezip(path.read_bytes(), lambda n, c: c + b" " if n == "contract.json" else c))
    assert cli(["inspect-model", str(path)]) == 1
    assert "INVALID" in capsys.readouterr().out
