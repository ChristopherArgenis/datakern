from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from datakern import Contract, Repository
from datakern.cli import main
from datakern.io import read_table

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "configs" / "contracts.default.json"
CSV = ROOT / "tests" / "fixtures" / "user_retention.csv"


def test_csv_is_coerced_by_schema(contract):
    rows = read_table(CSV, contract.schema)
    assert rows[0] == {"user_id": "u1", "session_count": 3, "churn_probability": 0.10}
    assert read_table(CSV)[0]["session_count"] == "3"


def test_validate_ok_and_failure(tmp_path, capsys):
    assert main(["validate", str(CONTRACT), str(CSV)]) == 0
    bad = tmp_path / "bad.jsonl"
    bad.write_text('{"user_id": "u1", "session_count": -1, "churn_probability": 0.5}\n')
    assert main(["validate", str(CONTRACT), str(bad), "--json"]) == 1
    out = json.loads(capsys.readouterr().out.split("\n", 1)[1])
    assert out["violations"][0]["code"] == "below_min"


def test_certify_then_verify(tmp_path):
    manifest = tmp_path / "m.json"
    assert main(["certify", str(CONTRACT), str(CSV), "-o", str(manifest), "--upstream", "a,b"]) == 0
    assert json.loads(manifest.read_text())["lineage"]["upstream_sources"] == ["a", "b"]
    assert main(["verify", str(manifest), str(CSV)]) == 0

    changed = tmp_path / "changed.csv"
    changed.write_text(CSV.read_text().replace("0.85", "0.86"))
    assert main(["verify", str(manifest), str(changed)]) == 1

    data = json.loads(manifest.read_text())
    data["dataset"]["row_count"] = 1
    manifest.write_text(json.dumps(data))
    assert main(["verify", str(manifest), str(CSV)]) == 1


def test_lint_contracts(tmp_path, capsys):
    shutil.copy(CONTRACT, tmp_path / "a.json")
    assert main(["lint-contracts", str(tmp_path)]) == 0

    clashing = Contract.load(CONTRACT).to_dict()
    clashing["schema"]["fields"].pop()
    (tmp_path / "b.json").write_text(json.dumps(clashing))
    (tmp_path / "c.json").write_text('{"contract_id": "x", "version": "one", "schema": {"fields": []}}')
    (tmp_path / "notes.json").write_text('{"unrelated": true}')
    assert main(["lint-contracts", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "same version, different definition" in out
    assert "invalid version" in out
    assert "3 contract(s) checked" in out


def test_usage_errors(tmp_path, capsys):
    assert main(["validate", str(tmp_path / "missing.json"), str(CSV)]) == 2
    assert main(["fsck", "--repo", str(tmp_path)]) == 2
    with pytest.raises(SystemExit):
        main(["nope"])


def test_fsck_log_and_runs(tmp_path, capsys, contract, rows):
    repo = Repository.init(tmp_path)
    repo.commit("certified", data={"users": rows}, contracts={"users": contract})
    assert main(["fsck", "--repo", str(tmp_path)]) == 0
    assert main(["log", "--repo", str(tmp_path)]) == 0
    assert "certified" in capsys.readouterr().out

    from datakern import DAG

    dag = DAG("demo")
    dag.add("one", lambda: 1)
    repo.engine().run(dag)
    assert main(["runs", "--repo", str(tmp_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["dag_name"] == "demo"

    data_path = repo._object_path(repo.snapshot("users").data_hash)
    data_path.write_bytes(b"corrupt")
    assert main(["fsck", "--repo", str(tmp_path)]) == 1
