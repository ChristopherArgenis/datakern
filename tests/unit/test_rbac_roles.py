from __future__ import annotations

from pathlib import Path

import pytest

from datakern import (
    ContractViolationError,
    DataAnalystWorkspace,
    DataEngineerWorkspace,
    DataScientistWorkspace,
    Permission,
    PermissionDeniedError,
    Policy,
    Principal,
    Role,
    acting_as,
    requires,
)
from datakern.core.exceptions import PolicyError
from datakern.roles.rbac import DEFAULT_GRANTS

ROOT = Path(__file__).resolve().parents[2]

eng = Principal("ada", [Role.DATA_ENGINEER])
ana = Principal("bob", ["data_analyst"])
sci = Principal("cy", [Role.DATA_SCIENTIST])
admin = Principal("root", [Role.PLATFORM_ADMIN])


def test_yaml_policy_matches_code_defaults():
    assert (
        Policy.from_yaml(ROOT / "configs" / "rbac_policies.yaml").to_dict()
        == Policy(DEFAULT_GRANTS).to_dict()
    )


def test_default_policy_matrix():
    p = Policy.default()
    assert p.allows(eng, Permission.CONTRACT_CREATE)
    assert not p.allows(ana, Permission.CONTRACT_CREATE)
    assert p.allows(ana, "view:derive")
    assert p.allows(sci, Permission.MODEL_REGISTER_STAGING)
    assert not p.allows(sci, Permission.DEPLOY_PRODUCTION)
    assert all(p.allows(admin, perm) for perm in Permission)
    assert not p.allows(None, Permission.SCHEMA_READ)


def test_policy_rejects_unknown_entries():
    with pytest.raises(PolicyError):
        Policy({"data_engineer": ["schema:read", "schema:raed"]})
    with pytest.raises(PolicyError):
        Policy({"superuser": ["*"]})
    with pytest.raises(PolicyError):
        Principal("x", ["god"])


def test_requires_decorator_denies_by_default():
    @requires(Permission.DEPLOY_PRODUCTION)
    def promote():
        return "promoted"

    with pytest.raises(PermissionDeniedError):
        promote()
    with acting_as(eng), pytest.raises(PermissionDeniedError):
        promote()
    with acting_as(admin):
        assert promote() == "promoted"
    with pytest.raises(PermissionDeniedError):
        promote()  # context restored


def test_engineer_ingest_certifies_and_commits(repo, rows, contract):
    ws = DataEngineerWorkspace(repo, eng)
    repo.stage("unrelated", [{"a": 1}])
    result = ws.ingest("users", rows, contract, upstream_sources=["raw_events_stream"])
    assert result.commit.author == "ada"
    assert result.commit.metadata["manifest_sha256"] == result.manifest.digest
    assert result.manifest.lineage.upstream_sources == ("raw_events_stream",)
    assert repo.datasets() == ["users"]
    assert list(repo.status()) == ["unrelated"]  # staging area untouched

    with pytest.raises(ContractViolationError):
        ws.ingest("users", [{"user_id": 1}], contract)
    assert len(repo.log()) == 1


def test_role_boundaries(repo, rows, contract):
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)
    analyst = DataAnalystWorkspace(repo, ana)
    with pytest.raises(PermissionDeniedError):
        DataEngineerWorkspace(repo, ana).ingest("users", rows, contract)
    with pytest.raises(PermissionDeniedError):
        DataEngineerWorkspace(repo, sci).define_contract("c", "1.0.0", [])

    view = analyst.derive_view(
        "users",
        where=lambda r: r["session_count"] > 0,
        aggregations={"n": ("user_id", "count"), "avg_churn": ("churn_probability", "mean")},
    )
    assert view == [{"n": 2, "avg_churn": pytest.approx(0.06)}]
    commit = analyst.publish_view("active_summary", view, source="users")
    assert commit.metadata == {"derived_from": "users"}
    assert analyst.profile("users")["row_count"] == 3

    scientist = DataScientistWorkspace(repo, sci)
    scientist.experiment("churn_v2")
    assert repo.current_branch() == "exp/churn_v2"
    assert scientist.training_data("users") == rows
    ic = scientist.register_inference_contract("churn_model", "0.1.0", input=contract, output=contract)
    assert len(ic.fingerprint) == 64
    with pytest.raises(PermissionDeniedError):
        DataScientistWorkspace(repo, ana).register_inference_contract(
            "m", "1", input=contract, output=contract
        )
