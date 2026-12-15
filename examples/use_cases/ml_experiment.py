"""Use case 2 — governed ML experimentation: isolated branches, tracked runs, gated promotion.

1. A Data Engineer certifies the ``customers`` training set on ``main``.
2. A Data Scientist runs two experiments, each on its own branch
   (``exp/baseline`` and ``exp/tuned``), and records parameters and metrics
   with ``log_experiment``. Production data is never touched.
3. The best model gets an inference contract: requests and predictions that
   violate it are rejected at the boundary.
4. The scientist cannot publish to ``main`` (protected branch). The Platform
   Admin promotes the winning branch; a strict promotion first refuses it
   because experiment records are not certified datasets, which is the
   expected outcome of ``require_manifests=True`` — the admin then promotes
   explicitly, with a reason that lands in the audit log.

Run it::

    PYTHONPATH=src python examples/use_cases/ml_experiment.py [workdir]
"""

from __future__ import annotations

import math
import random
import sys
import tempfile
from pathlib import Path
from typing import Any

import datakern as dk

ENGINEER = dk.Principal("ada", [dk.Role.DATA_ENGINEER])
SCIENTIST = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])
ADMIN = dk.Principal("root", [dk.Role.PLATFORM_ADMIN])


def customers(n: int = 400, seed: int = 11) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        tenure = rng.randint(0, 60)
        tickets = rng.randint(0, 8)
        logit = 1.2 - 0.08 * tenure + 0.45 * tickets + rng.gauss(0, 0.6)
        rows.append(
            {
                "customer_id": f"c{i:05d}",
                "tenure_months": tenure,
                "support_tickets": tickets,
                "churned": logit > 0,
            }
        )
    return rows


def train(rows: list[dict[str, Any]], *, lr: float, epochs: int, l2: float) -> dict[str, float]:
    """Plain logistic regression by gradient descent (no external ML dependency)."""
    w_tenure = w_tickets = bias = 0.0
    n = len(rows)
    for _ in range(epochs):
        g_t = g_k = g_b = 0.0
        for r in rows:
            x_t, x_k = r["tenure_months"] / 60, r["support_tickets"] / 8
            p = 1 / (1 + math.exp(-(w_tenure * x_t + w_tickets * x_k + bias)))
            err = p - float(r["churned"])
            g_t, g_k, g_b = g_t + err * x_t, g_k + err * x_k, g_b + err
        w_tenure -= lr * (g_t / n + l2 * w_tenure)
        w_tickets -= lr * (g_k / n + l2 * w_tickets)
        bias -= lr * g_b / n
    return {"w_tenure": w_tenure, "w_tickets": w_tickets, "bias": bias}


def predict(model: dict[str, float], row: dict[str, Any]) -> float:
    z = model["w_tenure"] * row["tenure_months"] / 60 + model["w_tickets"] * row["support_tickets"] / 8
    return 1 / (1 + math.exp(-(z + model["bias"])))


def accuracy(model: dict[str, float], rows: list[dict[str, Any]]) -> float:
    return sum((predict(model, r) > 0.5) == r["churned"] for r in rows) / len(rows)


EXPERIMENTS = {
    "baseline": {"lr": 0.5, "epochs": 20, "l2": 0.1},
    "tuned": {"lr": 2.0, "epochs": 150, "l2": 0.001},
}


def main(workdir: str | None = None, *, verbose: bool = True) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    root = Path(workdir or tempfile.mkdtemp(prefix="datakern-ml-"))
    repo = dk.Repository.init(root)

    # 1. Certified training data on main ------------------------------------------
    engineer = dk.DataEngineerWorkspace(repo, ENGINEER)
    features = engineer.define_contract(
        "cnt_customers", "1.0.0",
        [
            {"name": "customer_id", "type": "string", "unique": True},
            {"name": "tenure_months", "type": "int64", "min": 0, "max": 600},
            {"name": "support_tickets", "type": "int64", "min": 0},
            {"name": "churned", "type": "bool"},
        ],
        dataset_name="customers",
    )  # fmt: skip
    base = engineer.ingest("customers", customers(), features, upstream_sources=["crm.customers"])
    say(f"training set certified on main -> {base.commit.id[:12]}")

    # 2. Isolated experiments --------------------------------------------------------
    scientist = dk.DataScientistWorkspace(repo, SCIENTIST)
    results: dict[str, float] = {}
    for name, params in EXPERIMENTS.items():
        scientist.experiment(name, "main")  # exp/<name>, checked out
        rows = scientist.training_data("customers")
        split = int(len(rows) * 0.75)
        model = train(rows[:split], **params)
        acc = accuracy(model, rows[split:])
        commit = scientist.log_experiment(name, params=params, metrics={"val_accuracy": acc, **model})
        results[name] = acc
        say(f"exp/{name}: val_accuracy={acc:.3f} -> {commit.id[:12]}")
    best = max(results, key=lambda k: results[k])
    main_untouched = repo.resolve("main") == base.commit.id
    say(f"best experiment: {best}; main untouched: {main_untouched}")

    # 3. Inference contract ------------------------------------------------------------
    output = dk.Contract.define(
        "cnt_churn_score", "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "churn_score", "type": "float64", "min": 0, "max": 1},
        ],
    )  # fmt: skip
    request = dk.Contract.define(
        "cnt_churn_request",
        "1.0.0",
        [f.to_dict() for f in features.schema.fields if f.name != "churned"],
    )
    inference = scientist.register_inference_contract("churn", "2.0.0", input=request, output=output)
    good = [{"customer_id": "c99999", "tenure_months": 3, "support_tickets": 6}]
    bad = [{"customer_id": "c99998", "tenure_months": -4, "support_tickets": 1}]
    scored = inference.validate_output(
        [{"customer_id": r["customer_id"], "churn_score": 0.5} for r in inference.validate_input(good)]
    )
    try:
        inference.validate_input(bad)
        bad_rejected = False
    except dk.ContractViolationError as exc:
        bad_rejected = True
        detail = exc.report.counts_by_code() if exc.report is not None else str(exc)
        say(f"invalid inference request rejected: {detail}")

    # 4. Governed promotion ------------------------------------------------------------
    try:
        dk.PlatformAdminWorkspace(repo, SCIENTIST).promote(f"exp/{best}", "main")
        scientist_denied = False
    except dk.PermissionDeniedError:
        scientist_denied = True
        say("scientist promoting to main refused (deploy:production)")
    admin = dk.PlatformAdminWorkspace(repo, ADMIN)
    try:
        admin.promote(f"exp/{best}", "main", require_manifests=True)
        strict_refused = False
    except dk.StateError as exc:
        strict_refused = True
        say(f"strict promotion refused: {exc}")
    promoted = admin.promote(
        f"exp/{best}", "main", reason=f"churn model 2.0.0 ({best}, acc={results[best]:.3f})"
    )
    say(f"admin promoted exp/{best} -> main at {promoted[:12]}")
    record = scientist.experiment_results(best, "main")
    audit = admin.audit_log(verify=True)

    return {
        "root": str(root),
        "results": results,
        "best": best,
        "main_untouched_during_experiments": main_untouched,
        "record": record,
        "inference_fingerprint": inference.fingerprint,
        "scored": scored,
        "bad_request_rejected": bad_rejected,
        "scientist_promotion_denied": scientist_denied,
        "strict_promotion_refused": strict_refused,
        "promoted": promoted,
        "audit_actions": [e.get("action") for e in audit],
    }


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
