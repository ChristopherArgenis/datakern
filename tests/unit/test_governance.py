from __future__ import annotations

import json

import pytest

from datakern import (
    DataAnalystWorkspace,
    DataEngineerWorkspace,
    DataScientistWorkspace,
    PermissionDeniedError,
    PlatformAdminWorkspace,
    Policy,
    Principal,
    Role,
)
from datakern.core.exceptions import ConcurrentUpdateError, ObjectIntegrityError, StateError
from datakern.roles import InvalidTokenError, generate_secret, issue_token, verify_token

eng = Principal("ada", [Role.DATA_ENGINEER])
ana = Principal("bob", [Role.DATA_ANALYST])
sci = Principal("cy", [Role.DATA_SCIENTIST])
admin = Principal("root", [Role.PLATFORM_ADMIN])
SECRET = b"s" * 32


# --------------------------------------------------------------------------- #
# Tokens
# --------------------------------------------------------------------------- #
def test_token_roundtrip():
    token = issue_token(sci, SECRET, ttl_s=60, audience="telemetry", now=1000)
    assert verify_token(token, SECRET, audience="telemetry", now=1030) == sci
    assert len(generate_secret()) == 32


@pytest.mark.parametrize(
    ("mutate", "kwargs"),
    [
        (lambda t: t, {"now": 2000}),  # expired
        (lambda t: t, {"audience": "other", "now": 1010}),  # wrong audience
        (lambda t: t[:-2] + ("AA" if not t.endswith("AA") else "BB"), {"now": 1010}),  # bad signature
        (lambda t: t.replace(".", ""), {"now": 1010}),  # malformed
        (lambda t: "x" * 5000, {"now": 1010}),  # oversized
    ],
)
def test_token_rejections(mutate, kwargs):
    token = issue_token(sci, SECRET, ttl_s=60, audience="telemetry", now=1000)
    kwargs.setdefault("audience", "telemetry")
    with pytest.raises(InvalidTokenError):
        verify_token(mutate(token), SECRET, **kwargs)


def test_weak_secrets_are_refused():
    with pytest.raises(ValueError):
        issue_token(sci, b"short")


# --------------------------------------------------------------------------- #
# Protected branches & promotion
# --------------------------------------------------------------------------- #
def test_writes_to_protected_main_need_a_deploy_permission(repo, rows, contract):
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)  # deploy:ingestion
    DataAnalystWorkspace(repo, ana).publish_view("summary", [{"n": 3}], source="users")  # deploy:reporting

    scientist = DataScientistWorkspace(repo, sci)
    with pytest.raises(PermissionDeniedError):
        scientist._commit("sneak into prod", data={"users": rows[:1]})
    assert repo.read("users") == rows

    scientist.experiment("churn")
    commit = scientist._commit("experiment", data={"features": [{"x": 1}]})
    assert repo.branches()["exp/churn"] == commit.id


def test_log_experiment_records_params_and_metrics_on_experiment_branches(repo, rows, contract):
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)
    scientist = DataScientistWorkspace(repo, sci)
    with pytest.raises(PermissionDeniedError):
        scientist.log_experiment("on_main", params={"lr": 0.1}, metrics={"auc": 0.8})

    scientist.experiment("lr")
    commit = scientist.log_experiment("lr", params={"lr": 0.1, "depth": 3}, metrics={"auc": 0.81})
    assert commit.metadata["metrics"] == {"auc": 0.81}
    assert scientist.experiment_results("lr") == {
        "experiment": "lr",
        "param_depth": 3,
        "param_lr": 0.1,
        "metric_auc": 0.81,
    }
    with pytest.raises(PermissionDeniedError):
        DataScientistWorkspace(repo, ana).log_experiment("x", params={}, metrics={})


def test_custom_protected_branches(repo):
    policy = Policy.from_dict({"protected_branches": [], "roles": {"data_scientist": ["state:commit"]}})
    ws = DataScientistWorkspace(repo, sci, policy=policy)
    ws._commit("allowed: main is not protected in this policy", data={"t": [{"a": 1}]})


def test_promotion_is_fast_forward_and_admin_only(repo, rows, contract):
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)
    scientist = DataScientistWorkspace(repo, sci)
    scientist.experiment("v2")
    scientist._commit("features", data={"features": [{"x": 1}]})
    repo.checkout("main")

    with pytest.raises(PermissionDeniedError):
        PlatformAdminWorkspace(repo, eng).promote("exp/v2")

    admin_ws = PlatformAdminWorkspace(repo, admin)
    with pytest.raises(StateError, match="uncertified"):
        admin_ws.promote("exp/v2", require_manifests=True)
    new_tip = admin_ws.promote("exp/v2", reason="approved")
    assert repo.resolve("main") == new_tip
    assert repo.reflog("main")[-1]["action"].startswith("promote: exp/v2")

    # Diverged history cannot be promoted.
    repo.branch("old", "main~1")
    repo.checkout("old")
    repo.commit("diverge", data={"other": [{"z": 1}]})
    repo.checkout("main")
    with pytest.raises(StateError, match="fast-forward"):
        admin_ws.promote("old")

    previous = admin_ws.rollback("HEAD~1", reason="bad promotion")
    assert repo.resolve("main") == previous
    with pytest.raises(PermissionDeniedError):
        PlatformAdminWorkspace(repo, sci).rollback()


def test_certified_promotion(repo, rows, contract):
    repo.commit("seed", data={"seed": [{"a": 1}]})
    repo.branch("release", checkout=True)
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)
    repo.checkout("main")
    PlatformAdminWorkspace(repo, admin).promote("release", require_manifests=True)
    assert repo.read("users") == rows


def test_commit_refuses_branch_switch_after_authorization(repo):
    repo.commit("c", data={"t": [{"v": 1}]})
    repo.branch("other")
    with pytest.raises(ConcurrentUpdateError):
        repo.commit("racy", data={"t": [{"v": 2}]}, expected_branch="other")


# --------------------------------------------------------------------------- #
# Audit
# --------------------------------------------------------------------------- #
def test_every_decision_is_audited_and_chain_is_tamper_evident(repo, rows, contract):
    DataEngineerWorkspace(repo, eng).ingest("users", rows, contract)
    with pytest.raises(PermissionDeniedError):
        DataScientistWorkspace(repo, sci)._commit("x", data={"users": []})

    with pytest.raises(PermissionDeniedError):
        PlatformAdminWorkspace(repo, ana).audit_log()
    log = PlatformAdminWorkspace(repo, admin).audit_log()
    decisions = [(e["principal"], e["permission"], e["decision"]) for e in log]
    assert ("ada", "deploy:ingestion", "granted") in decisions
    assert ("cy", "deploy:production", "denied") in decisions
    assert ("bob", "audit:read", "denied") in decisions

    path = repo.dir / "audit.log"
    lines = path.read_text().splitlines()
    forged = json.loads(lines[3])
    forged["principal"] = "mallory"
    lines[3] = json.dumps(forged, sort_keys=True)
    path.write_text("\n".join(lines) + "\n")
    with pytest.raises(ObjectIntegrityError, match="entry 5"):
        repo.audit_log()

    path.write_text("\n".join(lines[:2] + lines[3:]) + "\n")  # deleting an entry also breaks it
    with pytest.raises(ObjectIntegrityError):
        repo.audit_log()
