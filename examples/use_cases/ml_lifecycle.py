"""Use case 5 — Capa 3: the model lifecycle from tracked training to three ways of serving.

1. A Data Engineer certifies ``customers`` on ``main``.
2. A Data Scientist freezes a feature snapshot (Capa 2) on ``exp/churn`` and
   runs a hyper-parameter sweep: every trial is a tracked run with its
   parameters, metric history, pinned inputs, environment and code fingerprint.
3. The best configuration is packaged with its inference contract, an input
   transformation (datakern expressions) and its dependencies, then validated:
   performance floor, no degradation against production, data drift, concept
   drift and a latency budget. Only a passing report admits it to ``staging``.
4. A Platform Admin promotes it to production on ``main``. A second version
   that is statistically worse than the champion is blocked by the gate; a
   third one is promoted and then rolled back after an incident.
5. The production model serves in batch (predictions committed with lineage),
   over authenticated HTTP RPC, and on a stream whose traffic shifts until the
   online monitor raises a ``drift_alert``.

Run it::

    PYTHONPATH=src python examples/use_cases/ml_lifecycle.py [workdir]
"""

from __future__ import annotations

import json
import math
import random
import sys
import tempfile
from pathlib import Path
from typing import Any

import datakern as dk
from datakern import ml
from datakern.roles.tokens import generate_secret, issue_token
from datakern.telemetry.serializers import decode_frame
from datakern.telemetry.streaming import KIND_EVENT, TelemetryStream

ENGINEER = dk.Principal("ada", [dk.Role.DATA_ENGINEER])
SCIENTIST = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])
ANALYST = dk.Principal("bob", [dk.Role.DATA_ANALYST])
ADMIN = dk.Principal("root", [dk.Role.PLATFORM_ADMIN])

CUSTOMER_FIELDS = [
    {"name": "customer_id", "type": "string", "unique": True},
    {"name": "tenure", "type": "int64", "min": 0, "max": 600},
    {"name": "tickets", "type": "int64", "min": 0},
    {"name": "churned", "type": "bool"},
]
FEATURES = ["tenure_years", "ticket_rate", "tickets"]


def customers(n: int, *, seed: int, shift: int = 0, start: int = 0) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        tenure = rng.randint(0, 72)
        tickets = rng.randint(0, 6) + shift
        z = -0.05 * tenure + 0.45 * tickets + 1.2 * tickets / (tenure + 1) - 0.6
        rows.append(
            {
                "customer_id": f"c{start + i:05d}",
                "tenure": tenure,
                "tickets": tickets,
                "churned": rng.random() < 1 / (1 + math.exp(-z)),
            }
        )
    return rows


def inference_contract(version: str) -> ml.InferenceContract:
    request = dk.Contract.define(
        "cnt_churn_request", "1.0.0", [f for f in CUSTOMER_FIELDS if f["name"] != "churned"]
    )
    response = dk.Contract.define(
        "cnt_churn_score",
        "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "score", "type": "float64", "min": 0, "max": 1},
            {"name": "score_label", "type": "bool"},
        ],
    )
    return ml.InferenceContract("churn", version, request, response)


TRANSFORM = {
    "tenure_years": dk.col("tenure") / 12,
    "ticket_rate": dk.col("tickets") / (dk.col("tenure") + 1),
    "tickets": dk.col("tickets"),
}


def with_features(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    fns = {k: e.compiled() for k, e in TRANSFORM.items()}
    return [{**r, **{k: fn(r) for k, fn in fns.items()}} for r in rows]


def main(workdir: str | None = None, *, verbose: bool = True) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    root = Path(workdir or tempfile.mkdtemp(prefix="datakern-ml-lifecycle-"))
    repo = dk.Repository.init(root)
    out: dict[str, Any] = {}

    # 1. Certified data ----------------------------------------------------------------
    engineer = dk.DataEngineerWorkspace(repo, ENGINEER)
    contract = engineer.define_contract("cnt_customers", "1.0.0", CUSTOMER_FIELDS, dataset_name="customers")
    engineer.ingest("customers", customers(1200, seed=1), contract, upstream_sources=["crm.customers"])

    # 2. Frozen features and a tracked sweep ------------------------------------------
    scientist = dk.DataScientistWorkspace(repo, SCIENTIST)
    scientist.experiment("churn", "main")
    feature_set = dk.FeatureSet(
        name="churn_features",
        version="1.0.0",
        source="customers",
        entity="customer_id",
        features={"tenure": dk.col("tenure"), "tickets": dk.col("tickets")},
        label=dk.col("churned"),
    )
    _, snap = scientist.snapshot_features(
        feature_set, split=dk.hash_split({"train": 0.75, "test": 0.25}, seed=7)
    )

    def train(run: ml.Run) -> dict[str, float]:
        rows = with_features(run.use_features(snap, "train"))
        fit, val = ml.train_test_split(rows, 0.25, seed=run.record.seed or 0)
        model = ml.LogisticRegression(
            FEATURES, lr=run.params["lr"], epochs=run.params["epochs"], l2=run.params["l2"]
        )
        model.fit(fit, "churned")
        scores = [p["score"] for p in model.predict(val)]
        labels = [r["churned"] for r in val]
        for epoch_frac, loss in ((0.5, 1.0), (1.0, ml.score("log_loss", labels, scores))):
            run.log_metric("val_log_loss", loss, step=int(run.params["epochs"] * epoch_frac))
        return {"val_auc": ml.score("roc_auc", labels, scores)}

    sweep = scientist.sweep(
        "churn",
        train,
        ml.grid({"lr": [0.05, 0.3], "epochs": [40, 160], "l2": [0.0, 0.01]}),
        objective="val_auc",
    )
    best = sweep.best
    out["trials"] = len(sweep.runs)
    out["best_params"] = best.params
    out["best_inputs"] = best.inputs
    auc = best.metrics["val_auc"]
    say(f"sweep: {len(sweep.runs)} tracked runs, best {best.run_id} {best.params} auc={auc:.3f}")

    # 3. Package, validate, stage ----------------------------------------------------
    train_rows = with_features(snap.partitions["train"])
    holdout = [
        {k: r[k] for k in ("customer_id", "tenure", "tickets", "churned")} for r in snap.partitions["test"]
    ]
    suite = ml.ValidationSuite(
        "churned",
        [
            ml.MetricFloor("roc_auc", min=0.7),
            ml.NoDegradation("roc_auc", tolerance=0.01),
            ml.DataDrift(["tenure", "tickets"], psi_max=0.2),
            ml.ConceptDrift(alpha=0.01),
            ml.LatencyBudget(p95_ms=25, batch_size=1, samples=100),
        ],
    )

    def package(version: str, model: Any, run: Any = None) -> ml.ModelPackage:
        return ml.ModelPackage.build(
            "churn",
            version,
            model,
            inference_contract(version),
            transform=TRANSFORM,
            passthrough=["customer_id"],
            run=run,
            packages=["pytest"],
        )

    fresh = customers(400, seed=2, start=50_000)
    v1 = package("1.0.0", ml.LogisticRegression(FEATURES, **best.params).fit(train_rows, "churned"), best)
    report = scientist.validate_model(v1, suite, holdout, reference=snap.partitions["train"], current=fresh)
    say("validation of churn@1.0.0:\n" + report.summary())
    scientist.register_model(v1, report)
    out["v1_report"] = report.passed

    # 4. Governed promotion, a blocked regression, a rollback -------------------------
    admin = dk.PlatformAdminWorkspace(repo, ADMIN)
    try:
        dk.PlatformAdminWorkspace(repo, SCIENTIST).promote_model("churn", "1.0.0", source="exp/churn")
        out["scientist_promotion_denied"] = False
    except dk.PermissionDeniedError:
        out["scientist_promotion_denied"] = True
    admin.promote_model("churn", "1.0.0", source="exp/churn", reason="first churn model")
    say("churn@1.0.0 promoted to production on main")

    weak = package("2.0.0", ml.MajorityClassifier().fit(train_rows, "churned"))
    weak_report = scientist.validate_model(
        weak, suite, holdout, reference=snap.partitions["train"], current=fresh
    )
    try:
        scientist.register_model(weak, weak_report)
        out["regression_blocked"] = False
    except dk.ModelValidationError as exc:
        out["regression_blocked"] = True
        out["regression_failures"] = sorted(r.name for r in exc.report.failures)
        say(f"churn@2.0.0 blocked by the gate: {out['regression_failures']}")

    v3 = package(
        "3.0.0", ml.LogisticRegression(FEATURES, lr=0.3, epochs=120, l2=0.001).fit(train_rows, "churned")
    )
    v3_report = scientist.validate_model(
        v3, suite, holdout, reference=snap.partitions["train"], current=fresh
    )
    scientist.register_model(v3, v3_report)
    admin.promote_model("churn", "3.0.0", source="exp/churn", reason="retrained")
    admin.rollback_model("churn", reason="incident: support escalations")
    registry = ml.ModelRegistry(repo, "main")
    out["production_after_rollback"] = registry.production("churn")["version"]
    out["stages"] = {e["version"]: e["stage"] for e in registry.entries("churn")}
    say(f"after rollback: {out['stages']}")

    # 5. Serving: batch, RPC, streaming ------------------------------------------------
    analyst = dk.DataAnalystWorkspace(repo, ANALYST)
    model = analyst.load_model("churn")
    out["served_fingerprint_matches_v1"] = model.fingerprint == v1.fingerprint
    requests = [{k: v for k, v in r.items() if k != "churned"} for r in customers(300, seed=3, start=90_000)]
    engineer.checkout("main")
    repo.commit("scoring batch", data={"to_score": requests})
    scored = analyst.score_batch(model, "to_score")
    out["batch_lineage"] = scored.metadata["predictions"]
    say(f"batch: {scored.metadata['predictions']['rows']} predictions committed -> {scored.id[:12]}")

    stream = TelemetryStream("churn-serving")
    feed = stream.subscribe()
    monitor = ml.DriftMonitor(snap.partitions["train"], ["tenure", "tickets"], window=200, check_every=50)
    predictor = ml.Predictor(model, stream=stream, monitor=monitor)
    secret = generate_secret()
    server = ml.serve_models(predictor, secret=secret)
    try:
        client = ml.ModelClient(
            f"http://127.0.0.1:{server.server_address[1]}",
            token=issue_token(ANALYST, secret, audience=ml.serving.SERVING_AUDIENCE),
        )
        rpc = client.predict("churn", requests[:2])
        try:
            client.predict("churn", [{"customer_id": "x", "tenure": -1, "tickets": 0}])
            out["rpc_rejects_bad_input"] = False
        except dk.ServingError:
            out["rpc_rejects_bad_input"] = True
    finally:
        server.shutdown()
    out["rpc"] = rpc
    say(f"rpc: {rpc[0]}")

    live = [{k: v for k, v in r.items() if k != "churned"} for r in customers(300, seed=4, start=95_000)]
    shifted = [
        {k: v for k, v in r.items() if k != "churned"} for r in customers(300, seed=5, shift=4, start=97_000)
    ]
    scorer = ml.StreamScorer(predictor, micro_batch=5)
    streamed = list(scorer.process([*live, *shifted]))
    frames = [decode_frame(raw) for raw in feed.poll()]
    events = [json.loads(f.payload) for f in frames if f.kind == KIND_EVENT]
    out["streamed"] = len(streamed)
    out["drift_alerts"] = [e for e in events if e["event"] == "drift_alert"]
    out["serving_stats"] = predictor.stats()
    say(f"stream: {len(streamed)} predictions, alerts: {[a['feature'] for a in out['drift_alerts']]}")
    return out


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
