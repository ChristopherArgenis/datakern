from __future__ import annotations

import json
import random

import pytest

import datakern as dk
from datakern.analytics import col, count_rows, from_records
from datakern.analytics.features import FeatureSet, freeze, hash_split, load, range_split, verify
from datakern.analytics.metrics import REGISTRY_DATASET, MetricRegistry, metric_from_dict
from datakern.cli import main as cli
from datakern.core.exceptions import FeatureSnapshotError, MetricDefinitionError

ana = dk.Principal("bob", [dk.Role.DATA_ANALYST])
sci = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])

ORDERS = [
    {
        "id": i,
        "country": ["MX", "US"][i % 2],
        "status": ["paid", "refunded", "paid"][i % 3],
        "amount": float(10 + i),
    }
    for i in range(12)
]
DEFS = {
    "metrics": [
        {
            "name": "revenue",
            "version": "1.0.0",
            "dataset": "orders",
            "measure": {"sum": "amount"},
            "filter": [["status", "==", "paid"]],
            "dimensions": ["country"],
            "unit": "MXN",
            "description": "Paid order value.",
        },
        {
            "name": "paid_orders",
            "version": "1.0.0",
            "dataset": "orders",
            "measure": {"count_rows": True},
            "filter": [["status", "==", "paid"]],
            "dimensions": ["country"],
        },
        {
            "name": "aov",
            "version": "1.0.0",
            "ratio": {"numerator": "revenue@1.0.0", "denominator": "paid_orders@1.0.0"},
            "dimensions": ["country"],
        },
    ]
}


def paid(rows, country=None):
    return [r for r in rows if r["status"] == "paid" and (country is None or r["country"] == country)]


# --------------------------------------------------------------------------- #
# Metrics
# --------------------------------------------------------------------------- #
def test_metric_values_match_a_hand_computation():
    reg = MetricRegistry.from_dict(DEFS)
    assert reg.compute("revenue", ORDERS).value == sum(r["amount"] for r in paid(ORDERS))
    by = {r["country"]: r["aov"] for r in reg.compute("aov", ORDERS, by=["country"]).rows}
    for country in ("MX", "US"):
        rows = paid(ORDERS, country)
        assert by[country] == pytest.approx(sum(r["amount"] for r in rows) / len(rows))


def test_conflicting_redefinition_is_refused_but_identical_is_idempotent():
    reg = MetricRegistry.from_dict(DEFS)
    same = dict(DEFS["metrics"][0], description="Docs may change without a new version.")
    reg.register(metric_from_dict(same))
    changed = dict(DEFS["metrics"][0], filter=[["status", "in", ["paid", "refunded"]]])
    with pytest.raises(MetricDefinitionError, match="already defined differently"):
        reg.register(metric_from_dict(changed))
    reg.register(metric_from_dict(dict(changed, version="1.1.0")))
    assert reg.versions("revenue") == ["1.0.0", "1.1.0"]
    assert reg.get("revenue").version == "1.1.0"
    assert reg.compute("revenue", ORDERS, version="1.0.0").value != reg.compute("revenue", ORDERS).value


def test_shorthand_and_full_expression_definitions_share_a_fingerprint():
    short = metric_from_dict(DEFS["metrics"][0])
    full = metric_from_dict(dict(DEFS["metrics"][0], measure={"expr": col("amount").sum().to_dict()}))
    assert short.fingerprint == full.fingerprint


def test_only_declared_dimensions():
    reg = MetricRegistry.from_dict(DEFS)
    with pytest.raises(MetricDefinitionError, match="declared dimensions"):
        reg.compute("revenue", ORDERS, by=["status"])


@pytest.mark.parametrize(
    "bad",
    [
        {"name": "Revenue", "version": "1.0.0", "dataset": "o", "measure": {"sum": "a"}},
        {"name": "r", "version": "1.0", "dataset": "o", "measure": {"sum": "a"}},
        {"name": "r", "version": "1.0.0", "dataset": "o", "measure": {"sum": "a"}, "sql": "DROP"},
        {"name": "r", "version": "1.0.0", "dataset": "o", "measure": {"explode": "a"}},
        {"name": "r", "version": "1.0.0", "dataset": "o", "measure": {"expr": {"col": "a"}}},
        {
            "name": "r",
            "version": "1.0.0",
            "dataset": "o",
            "measure": {"sum": "a"},
            "filter": [["a", "~=", 1]],
        },
        {"name": "r", "version": "1.0.0", "ratio": {"numerator": "a", "denominator": "b@1.0.0"}},
    ],
)
def test_malformed_definitions_are_rejected(bad):
    with pytest.raises(MetricDefinitionError):
        metric_from_dict(bad)


def test_ratio_components_must_exist_and_support_its_dimensions():
    reg = MetricRegistry()
    with pytest.raises(MetricDefinitionError, match="unknown metric"):
        reg.define(name="r", version="1.0.0", ratio={"numerator": "a@1.0.0", "denominator": "b@1.0.0"})
    reg.define(name="a", version="1.0.0", dataset="o", measure={"sum": "x"})
    reg.define(name="b", version="1.0.0", dataset="o", measure={"count_rows": True})
    with pytest.raises(MetricDefinitionError, match="declared dimensions"):
        reg.define(
            name="r",
            version="1.0.0",
            ratio={"numerator": "a@1.0.0", "denominator": "b@1.0.0"},
            dimensions=["country"],
        )


def test_ratio_with_zero_denominator_is_null():
    reg = MetricRegistry.from_dict(DEFS)
    assert reg.compute("aov", [r for r in ORDERS if r["status"] == "refunded"]).value is None


def test_analyst_workflow_with_lineage(repo):
    repo.commit("orders", data={"orders": ORDERS})
    analyst = dk.DataAnalystWorkspace(repo, ana)
    analyst.define_metrics(MetricRegistry.from_dict(DEFS))
    assert REGISTRY_DATASET in repo.datasets()
    result = analyst.compute_metric("aov", by=["country"])
    commit = analyst.publish_metric(result)
    assert commit.metadata["metric"] == "aov@1.0.0"
    assert commit.metadata["sources"] == [
        {"dataset": "orders", "snapshot": repo.snapshot("orders", "HEAD~2").id}
    ]
    assert repo.read("metric.aov") == result.rows
    # A conflicting definition can never be merged into the stored registry.
    conflicting = MetricRegistry()
    conflicting.define(name="revenue", version="1.0.0", dataset="orders", measure={"sum": "amount"})
    with pytest.raises(MetricDefinitionError):
        analyst.define_metrics(conflicting)
    # Scientists consume metrics but cannot define them.
    with pytest.raises(dk.PermissionDeniedError):
        dk.DataAnalystWorkspace(repo, sci).define_metrics(MetricRegistry.from_dict(DEFS))


def test_registry_round_trips_through_the_repository(repo):
    reg = MetricRegistry.from_dict(DEFS)
    repo.commit("registry", data={REGISTRY_DATASET: reg.to_records()})
    again = MetricRegistry.from_repo(repo)
    assert [m.fingerprint for m in again] == [m.fingerprint for m in reg]
    tampered = reg.to_records()
    revenue = next(r for r in tampered if r["name"] == "revenue")
    revenue["definition"] = revenue["definition"].replace("amount", "id")
    with pytest.raises(MetricDefinitionError, match="fingerprint"):
        MetricRegistry.from_records(tampered)


def test_lint_metrics_cli(tmp_path, capsys):
    (tmp_path / "a.yaml").write_text(json.dumps(DEFS))
    assert cli(["lint-metrics", str(tmp_path)]) == 0
    clash = {"metrics": [dict(DEFS["metrics"][0], measure={"max": "amount"})]}
    (tmp_path / "b.json").write_text(json.dumps(clash))
    assert cli(["lint-metrics", str(tmp_path)]) == 1
    assert "already defined differently" in capsys.readouterr().out


def test_reference_metrics_lint_cleanly():
    from pathlib import Path

    assert cli(["lint-metrics", str(Path(__file__).resolve().parents[2] / "configs")]) == 0


# --------------------------------------------------------------------------- #
# Feature snapshots
# --------------------------------------------------------------------------- #
def events(n_users=120, n=1500, seed=3):
    rng = random.Random(seed)
    return [
        {
            "user_id": f"u{rng.randrange(n_users):03d}",
            "amount": round(rng.uniform(1, 50), 2),
            "day": rng.randint(1, 60),
            "churned": rng.random() < 0.3,
        }
        for _ in range(n)
    ]


CHURN = FeatureSet(
    name="churn",
    version="1.0.0",
    source="events",
    entity="user_id",
    features={"sessions": count_rows(), "spend": col("amount").sum(), "last_day": col("day").max()},
    label=col("churned").max().alias("churned"),
)
SPLIT = hash_split({"train": 0.7, "valid": 0.15, "test": 0.15}, seed=42)


def test_freeze_partitions_and_metadata(repo):
    repo.commit("events", data={"events": events()})
    snap = freeze(repo, CHURN, split=SPLIT)
    parts = snap.partitions
    entities = [r["user_id"] for p in parts.values() for r in p]
    assert len(entities) == len(set(entities)) == 120
    assert set(parts["train"][0]) == {"user_id", "sessions", "spend", "last_day", "churned"}
    meta = snap.metadata
    assert meta["source"] == {"dataset": "events", "snapshot": repo.snapshot("events").id}
    assert meta["split"] == {
        "method": "hash",
        "fractions": [["train", 0.7], ["valid", 0.15], ["test", 0.15]],
        "seed": 42,
    }
    assert sum(p["rows"] for p in meta["partitions"].values()) == 120
    assert 0.55 < meta["partitions"]["train"]["fraction"] < 0.85
    assert meta["partitions"]["train"]["label"]["counts"]


def test_partitions_are_stable_under_reordering_and_growth(repo):
    data = events()
    repo.commit("events", data={"events": data})
    first = freeze(repo, CHURN, split=SPLIT)
    shuffled = list(data)
    random.Random(9).shuffle(shuffled)
    grown = shuffled + [{"user_id": f"new{i}", "amount": 1.0, "day": 1, "churned": False} for i in range(40)]
    repo.commit("events v2", data={"events": grown})
    second = freeze(repo, CHURN, split=SPLIT)
    where = {r["user_id"]: p for p, rows in second.partitions.items() for r in rows}
    for part, rows in first.partitions.items():
        assert all(where[r["user_id"]] == part for r in rows)


def test_seed_and_sampling_are_deterministic(repo):
    repo.commit("events", data={"events": events()})
    a = freeze(repo, CHURN, split=SPLIT, sample=0.5, sample_seed=1)
    b = freeze(repo, CHURN, split=SPLIT, sample=0.5, sample_seed=1)
    c = freeze(repo, CHURN, split=hash_split({"train": 0.7, "valid": 0.15, "test": 0.15}, seed=7))
    assert a.partitions == b.partitions
    assert a.metadata["rows"]["sampled"] < 100
    assert c.partitions["train"] != freeze(repo, CHURN, split=SPLIT).partitions["train"]


def test_range_split(repo):
    repo.commit("events", data={"events": events()})
    snap = freeze(repo, CHURN, split=range_split("last_day", {"early": (None, 50), "late": (50, None)}))
    assert all(r["last_day"] < 50 for r in snap.partitions["early"])
    assert all(r["last_day"] >= 50 for r in snap.partitions["late"])
    with pytest.raises(FeatureSnapshotError, match="not an output"):
        freeze(repo, CHURN, split=range_split("amount", {"a": (None, 1)}))


def test_commit_load_and_verify(repo):
    repo.commit("events", data={"events": events()})
    analyst = dk.DataAnalystWorkspace(repo, ana)
    commit, snap = analyst.snapshot_features(CHURN, split=SPLIT, sample=0.8, sample_seed=5)
    assert {
        "features.churn.train",
        "features.churn.valid",
        "features.churn.test",
        "features.churn.meta",
    } <= set(repo.datasets())
    assert commit.metadata["feature_snapshot"]["fingerprint"] == CHURN.fingerprint
    loaded = load(repo, "churn")
    assert list(loaded.partitions) == ["train", "valid", "test"]
    assert loaded.partitions == snap.partitions
    assert loaded.feature_set.fingerprint == CHURN.fingerprint
    # The source moves on; the snapshot stays verifiable against its pinned input.
    repo.commit("events v2", data={"events": events(seed=4)})
    assert verify(repo, "churn")["fingerprint"] == CHURN.fingerprint


def test_verify_detects_tampering(repo):
    repo.commit("events", data={"events": events()})
    dk.DataAnalystWorkspace(repo, ana).snapshot_features(CHURN, split=SPLIT)
    train = repo.read("features.churn.train")
    train[0]["spend"] += 1
    repo.commit("tamper", data={"features.churn.train": train})
    with pytest.raises(FeatureSnapshotError, match="recorded hash"):
        verify(repo, "churn")


def test_certified_feature_partitions(repo, tmp_path):
    repo.commit("events", data={"events": events()})
    contract = dk.Contract.define(
        "cnt_churn_features",
        "1.0.0",
        [
            {"name": "user_id", "type": "string", "unique": True},
            {"name": "sessions", "type": "int64", "min": 1},
            {"name": "spend", "type": "float64", "min": 0},
            {"name": "last_day", "type": "int64", "min": 1, "max": 60},
            {"name": "churned", "type": "bool"},
        ],
    )
    certified = FeatureSet(**{**_fs_kwargs(), "contract": contract})
    dk.DataAnalystWorkspace(repo, ana).snapshot_features(certified, split=SPLIT)
    snap = repo.snapshot("features.churn.train")
    assert snap.manifest is not None
    assert snap.manifest.lineage.upstream_sources == (f"events@{repo.snapshot('events').id}",)
    snap.manifest.verify(repo.read("features.churn.train"))
    assert verify(repo, "churn")


def _fs_kwargs():
    return {
        "name": "churn",
        "version": "1.0.0",
        "source": "events",
        "entity": "user_id",
        "features": {"sessions": count_rows(), "spend": col("amount").sum(), "last_day": col("day").max()},
        "label": col("churned").max().alias("churned"),
    }


def test_protected_branch_rules_apply(repo):
    repo.commit("events", data={"events": events()})
    scientist = dk.DataScientistWorkspace(repo, sci)
    with pytest.raises(dk.PermissionDeniedError):
        scientist.snapshot_features(CHURN, split=SPLIT)
    scientist.experiment("features")
    scientist.snapshot_features(CHURN, split=SPLIT)
    assert "features.churn.train" in repo.datasets("exp/features")
    assert "features.churn.train" not in repo.datasets("main")


def test_row_level_feature_sets_and_validation(repo):
    repo.commit("users", data={"users": [{"id": "a", "x": 1}, {"id": "b", "x": 2}, {"id": "a", "x": 3}]})
    row_level = FeatureSet(
        name="u", version="1.0.0", source="users", entity="id", features=[(col("x") * 2).alias("x2")]
    )
    with pytest.raises(FeatureSnapshotError, match="appears twice"):
        freeze(repo, row_level)
    ok = freeze(
        repo,
        FeatureSet(
            name="u",
            version="1.0.0",
            source="users",
            entity="id",
            features={"x2": col("x") * 2},
            filter=col("x") > 1,
        ),
    )
    assert sorted(r["x2"] for r in ok.partitions["all"]) == [4, 6]
    with pytest.raises(FeatureSnapshotError, match="mix of aggregated"):
        FeatureSet(
            name="m",
            version="1.0.0",
            source="users",
            entity="id",
            features={"a": col("x"), "b": col("x").sum()},
        )
    with pytest.raises(FeatureSnapshotError, match="must differ"):
        FeatureSet(name="m", version="1.0.0", source="users", entity="id", features={"id": col("x")})
    with pytest.raises(FeatureSnapshotError, match="add up to 1"):
        hash_split({"a": 0.5, "b": 0.4})
    with pytest.raises(FeatureSnapshotError):
        freeze(
            repo,
            FeatureSet(name="m", version="1.0.0", source="users", entity="id", features={"y": col("nope")}),
        )


def test_feature_frames_plug_into_lazy_queries(repo):
    repo.commit("events", data={"events": events()})
    snap = freeze(repo, CHURN, split=SPLIT)
    heavy = snap.frame("train").filter(col("spend") > 300).count()
    assert heavy == sum(1 for r in snap["train"] if r["spend"] > 300)
    m = snap.frame("train").to_matrix(["sessions", "spend"])
    assert m.shape == (len(snap["train"]), 2)
    assert from_records(snap["test"]).columns == ["user_id", "sessions", "spend", "last_day", "churned"]
