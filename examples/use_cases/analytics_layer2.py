"""Use case 4 — Capa 2: lazy queries, versioned metrics and frozen feature snapshots.

1. A Data Engineer certifies two days of ``orders`` on ``main``.
2. A Data Analyst explores them with a lazy query: the optimizer pushes the
   filter below the join and prunes unused columns before anything runs.
3. The analyst declares ``revenue``, ``paid_orders`` and ``aov`` once, with
   versions. A second, conflicting ``revenue@1.0.0`` is refused; the change
   lands as ``revenue@1.1.0`` and both versions stay computable. Results are
   published with their lineage (metric fingerprint + source snapshots).
4. The analyst freezes a feature snapshot of per-customer aggregates with a
   deterministic hash split. A day later new orders arrive: the snapshot still
   verifies against its pinned source, and customers already assigned never
   change partition in a new snapshot.
5. A Data Scientist loads the frozen training partition as a matrix.

Run it::

    PYTHONPATH=src python examples/use_cases/analytics_layer2.py [workdir]
"""

from __future__ import annotations

import random
import sys
import tempfile
from pathlib import Path
from typing import Any

import datakern as dk
from datakern.analytics.features import load, verify

ENGINEER = dk.Principal("ada", [dk.Role.DATA_ENGINEER])
ANALYST = dk.Principal("bob", [dk.Role.DATA_ANALYST])
ANALYST_2 = dk.Principal("eve", [dk.Role.DATA_ANALYST])
SCIENTIST = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])

ORDER_FIELDS = [
    {"name": "order_id", "type": "string", "unique": True},
    {"name": "customer_id", "type": "string"},
    {"name": "day", "type": "int64", "min": 1},
    {"name": "status", "type": "string", "allowed_values": ["paid", "refunded"]},
    {"name": "amount", "type": "float64", "min": 0},
]
CUSTOMER_FIELDS = [
    {"name": "customer_id", "type": "string", "unique": True},
    {"name": "country", "type": "string"},
]

METRICS = {
    "metrics": [
        {
            "name": "revenue",
            "version": "1.0.0",
            "dataset": "orders",
            "measure": {"sum": "amount"},
            "dimensions": ["day", "status"],
            "unit": "MXN",
            "description": "Gross order value.",
        },
        {
            "name": "paid_orders",
            "version": "1.0.0",
            "dataset": "orders",
            "measure": {"count_rows": True},
            "filter": [["status", "==", "paid"]],
            "dimensions": ["day"],
        },
    ]
}


def orders(days: range, n_customers: int, seed: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    return [
        {
            "order_id": f"o{day:02d}-{i:04d}",
            "customer_id": f"c{rng.randrange(n_customers):03d}",
            "day": day,
            "status": "refunded" if rng.random() < 0.1 else "paid",
            "amount": round(rng.uniform(5, 120), 2),
        }
        for day in days
        for i in range(150)
    ]


def main(workdir: str | None = None, *, verbose: bool = True) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    root = Path(workdir or tempfile.mkdtemp(prefix="datakern-capa2-"))
    repo = dk.Repository.init(root)
    out: dict[str, Any] = {}

    # 1. Certified sources ---------------------------------------------------------
    engineer = dk.DataEngineerWorkspace(repo, ENGINEER)
    c_orders = engineer.define_contract("cnt_orders", "1.0.0", ORDER_FIELDS, dataset_name="orders")
    c_customers = engineer.define_contract(
        "cnt_customers", "1.0.0", CUSTOMER_FIELDS, dataset_name="customers"
    )
    rng = random.Random(1)
    customers = [{"customer_id": f"c{i:03d}", "country": rng.choice(["MX", "US", "CO"])} for i in range(200)]
    engineer.ingest("customers", customers, c_customers, upstream_sources=["crm.customers"])
    day2 = engineer.ingest("orders", orders(range(1, 3), 160, 7), c_orders, upstream_sources=["pos.orders"])
    say(f"orders for days 1-2 certified on main -> {day2.commit.id[:12]}")

    # 2. Lazy exploration ------------------------------------------------------------
    analyst = dk.DataAnalystWorkspace(repo, ANALYST)
    query = (
        analyst.lazy("orders")
        .join(analyst.lazy("customers"), on="customer_id")
        .filter((dk.col("status") == "paid") & (dk.col("country") == "MX"))
        .group_by("day")
        .agg(dk.col("amount").sum().alias("revenue"), dk.count_rows().alias("orders"))
        .sort("day")
    )
    plan = query.explain()
    say("optimized plan:\n" + plan)
    out["mx_revenue_by_day"] = query.collect()
    out["filters_pushed_below_join"] = plan.index("JOIN") < plan.index("FILTER") and plan.count("FILTER") == 2

    # 3. Versioned metrics -------------------------------------------------------------
    analyst.define_metrics(dk.MetricRegistry.from_dict(METRICS))
    aov = dk.MetricRegistry()
    aov.define(name="revenue", version="1.1.0", dataset="orders", measure={"sum": "amount"},
               filter=[["status", "==", "paid"]], dimensions=["day"], unit="MXN",
               description="Net revenue: refunds excluded.")  # fmt: skip
    aov.define(name="paid_orders", **{k: v for k, v in METRICS["metrics"][1].items() if k != "name"})
    aov.define(name="aov", version="1.0.0", unit="MXN",
               ratio={"numerator": "revenue@1.1.0", "denominator": "paid_orders@1.0.0"},
               dimensions=["day"])  # fmt: skip
    conflicting = dk.MetricRegistry()
    conflicting.define(name="revenue", version="1.0.0", dataset="orders", measure={"sum": "amount"},
                       filter=[["status", "==", "paid"]])  # fmt: skip
    try:
        dk.DataAnalystWorkspace(repo, ANALYST_2).define_metrics(conflicting)
        out["conflict_refused"] = False
    except dk.MetricDefinitionError as exc:
        out["conflict_refused"] = True
        say(f"conflicting definition refused: {exc}")
    analyst.define_metrics(aov, message="revenue 1.1.0 (net) + aov")
    out["revenue_versions"] = analyst.metrics().versions("revenue")
    out["gross"] = analyst.compute_metric("revenue", version="1.0.0").value
    out["net"] = analyst.compute_metric("revenue").value
    result = analyst.compute_metric("aov", by=["day"])
    published = analyst.publish_metric(result)
    out["aov_by_day"] = result.rows
    out["aov_lineage"] = published.metadata
    say(f"revenue gross={out['gross']:.2f} net={out['net']:.2f}; aov by day published -> {published.id[:12]}")

    # 4. Frozen feature snapshot ----------------------------------------------------------
    features = dk.FeatureSet(
        name="customer_value",
        version="1.0.0",
        source="orders",
        entity="customer_id",
        filter=dk.col("status") == "paid",
        features={
            "orders": dk.count_rows(),
            "spend": dk.col("amount").sum(),
            "avg_ticket": dk.col("amount").mean(),
            "last_day": dk.col("day").max(),
        },
    )
    split = dk.hash_split({"train": 0.8, "test": 0.2}, seed=2026)
    commit, snap = analyst.snapshot_features(features, split=split)
    say(f"feature snapshot {snap.metadata['rows']} -> {commit.id[:12]}")
    day3 = orders(range(1, 3), 160, 7) + orders(range(3, 4), 200, 8)  # day 3 appended, new customers too
    engineer.ingest("orders", day3, c_orders, upstream_sources=["pos.orders"])
    out["verified_after_new_data"] = verify(repo, "customer_value")["source"] == snap.metadata["source"]
    fresh = dk.FeatureSet.from_dict(features.definition())
    later = analyst.snapshot_features(fresh, split=split)[1]
    before = {r["customer_id"]: p for p, rows in snap.partitions.items() for r in rows}
    after = {r["customer_id"]: p for p, rows in later.partitions.items() for r in rows}
    out["moved_entities"] = sum(1 for c, p in before.items() if after[c] != p)
    out["new_entities"] = len(after.keys() - before.keys())
    say(f"new snapshot: {out['new_entities']} new customers, {out['moved_entities']} moved partition")

    # 5. Scientist consumes the frozen partition ------------------------------------------
    scientist = dk.DataScientistWorkspace(repo, SCIENTIST)
    scientist.experiment("value-model", "main")
    frozen = load(repo, "customer_value", "main")
    matrix = frozen.frame("train").to_matrix(["orders", "spend", "avg_ticket"])
    out["train_shape"] = matrix.shape
    out["train_rows"] = len(later.partitions["train"])
    say(f"train matrix {matrix.shape}")
    return out


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
