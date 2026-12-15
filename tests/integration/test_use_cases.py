"""The executable use cases in ``examples/use_cases`` must keep working end to end."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "examples" / "use_cases"))

import certified_etl
import ml_experiment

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
