"""The executable use cases in ``examples/use_cases`` must keep working end to end."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "examples" / "use_cases"))

import analytics_layer2
import certified_etl
import ml_experiment
import ml_lifecycle

import datakern as dk

pytestmark = pytest.mark.integration


def test_certified_etl(tmp_path):
    r = certified_etl.main(str(tmp_path), verbose=False)
    assert r["drift_rejected"] and r["main_unchanged_after_rejection"]
    assert set(r["drift_violations"]) == {"unexpected_field", "missing_field", "type_mismatch"}
    assert r["contract_versions"] == ["1.0.0", "1.1.0"]
    assert any("orders.amount: mean shifted" in a for a in r["alerts"])
    assert r["rolled_back_to"] == r["day2"]
    repo = dk.Repository.open(tmp_path)
    assert repo.resolve("main") == r["day2"]
    assert repo.read("orders", r["day3"])  # rollback deletes nothing
    assert r["main_rows"] == 300 and r["main_has_channel"]


def test_ml_experiment(tmp_path):
    r = ml_experiment.main(str(tmp_path), verbose=False)
    assert r["main_untouched_during_experiments"]
    assert r["best"] == "tuned" and r["results"]["tuned"] > r["results"]["baseline"]
    assert r["record"]["metric_val_accuracy"] == pytest.approx(r["results"]["tuned"])
    assert r["record"]["param_epochs"] == 150
    assert r["bad_request_rejected"] and r["scientist_promotion_denied"] and r["strict_promotion_refused"]
    assert r["scored"] == [{"customer_id": "c99999", "churn_score": 0.5}]
    repo = dk.Repository.open(tmp_path)
    assert repo.resolve("main") == r["promoted"] == repo.resolve("exp/tuned")
    assert r["audit_actions"].count("log_experiment") == 2


def test_live_inference():
    pytest.importorskip("websockets")
    import live_inference

    r = live_inference.main(requests=600, shift_at=300, verbose=False)
    assert r["predictions_received"] == 600
    assert r["events"][0] == "model_loaded"
    assert len(r["drift_alerts"]) == 1
    assert r["shift_at"] <= r["alert_at"] < r["shift_at"] + 100  # detected within one window
    assert r["drift_alerts"][0]["feature"] == "support_tickets"


def test_analytics_layer2(tmp_path):
    r = analytics_layer2.main(str(tmp_path), verbose=False)
    assert r["filters_pushed_below_join"]
    assert [row["day"] for row in r["mx_revenue_by_day"]] == [1, 2]
    assert r["conflict_refused"] and r["revenue_versions"] == ["1.0.0", "1.1.0"]
    assert r["gross"] > r["net"] > 0
    lineage = r["aov_lineage"]
    assert lineage["metric"] == "aov@1.0.0" and lineage["metric_fingerprint"] and lineage["sources"]
    assert all(row["aov"] > 0 for row in r["aov_by_day"])
    assert r["verified_after_new_data"]
    assert r["new_entities"] > 0 and r["moved_entities"] == 0
    assert r["train_shape"] == (r["train_rows"], 3)


def test_ml_lifecycle(tmp_path):
    r = ml_lifecycle.main(str(tmp_path), verbose=False)
    assert r["trials"] == 8 and set(r["best_params"]) == {"lr", "epochs", "l2"}
    (features_input,) = r["best_inputs"]
    assert features_input["features"] == "churn_features" and features_input["partition"] == "train"
    assert r["v1_report"] and r["scientist_promotion_denied"]
    assert r["regression_blocked"] and "no_degradation_roc_auc" in r["regression_failures"]
    assert r["production_after_rollback"] == "1.0.0"
    assert r["stages"] == {"1.0.0": "production", "3.0.0": "archived"}
    assert r["served_fingerprint_matches_v1"]
    assert r["batch_lineage"]["model"] == "churn@1.0.0" and r["batch_lineage"]["rows"] == 300
    assert r["rpc_rejects_bad_input"] and len(r["rpc"]) == 2
    assert r["streamed"] == 600
    assert [a["feature"] for a in r["drift_alerts"]] == ["tickets"]
    assert r["serving_stats"]["rows"] == 602
    repo = dk.Repository.open(tmp_path)
    assert "runs.churn" in repo.datasets("exp/churn") and "runs.churn" not in repo.datasets("main")
