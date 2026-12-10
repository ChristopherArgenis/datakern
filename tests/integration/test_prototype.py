"""The Bloque 3 functional prototype must keep working end to end."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("websockets")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "examples"))

import prototype

import datakern as dk

pytestmark = pytest.mark.integration


def test_prototype_end_to_end(tmp_path):
    use_docker = False if os.environ.get("DATAKERN_SKIP_DOCKER") == "1" else None
    result = prototype.main(str(tmp_path), use_docker=use_docker, verbose=False)

    assert result["placements"] == {
        "load": "local",
        "features": "serverless",
        "model": result["placements"]["model"],
        "report": "local",
    }
    assert result["placements"]["model"] in ("container", "process")
    assert result["model"]["n"] == 200
    assert result["cached_on_rerun"] == ["features", "model", "report"]
    assert result["serverless_invocations"] == 1  # second run served from checkpoints
    assert result["events"].count("run_finished") == 2
    assert result["events"].count("node_cached") == 3
    assert result["unauthorized_promotion_denied"] is True

    repo = dk.Repository.open(tmp_path)
    assert repo.resolve("main") == result["main"]
    assert repo.resolve("dev") == result["promoted"]
    assert len(repo.read("users", "main")) == 200
    audit = repo.audit_log(verify=True)
    assert len(audit) == result["audit_entries"]
    assert any(e["decision"] == "denied" and e["permission"] == "deploy:production" for e in audit)
