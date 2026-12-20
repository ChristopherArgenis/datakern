"""RBAC / security audit (spec section 6): privilege escalation across roles,
code injection through manipulated documents, and protected endpoints called
without valid cryptographic tokens.
"""

from __future__ import annotations

import base64
import json
import pickle
from pathlib import Path

import pytest

from datakern import (
    Contract,
    DataAnalystWorkspace,
    DataEngineerWorkspace,
    DataScientistWorkspace,
    Manifest,
    PermissionDeniedError,
    PlatformAdminWorkspace,
    Policy,
    Principal,
    Role,
    build_manifest,
)
from datakern.core.exceptions import (
    ComputeError,
    ContractDefinitionError,
    ManifestIntegrityError,
    ObjectIntegrityError,
    PolicyError,
)
from datakern.deploy.worker import read_result
from datakern.roles import InvalidTokenError, issue_token, verify_token

pytestmark = pytest.mark.adversary

SECRET = b"k" * 32
ENG = Principal("ada", [Role.DATA_ENGINEER])
ANA = Principal("bob", [Role.DATA_ANALYST])
SCI = Principal("cy", [Role.DATA_SCIENTIST])
ADMIN = Principal("root", [Role.PLATFORM_ADMIN])


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


# --------------------------------------------------------------------------- #
# Tokens
# --------------------------------------------------------------------------- #
def test_forged_role_upgrade_in_token_payload_is_rejected():
    token = issue_token(ANA, SECRET, audience="datakern-serverless")
    body, signature = token.split(".")
    payload = json.loads(_unb64(body))
    payload["roles"] = ["platform_admin"]
    forged = _b64(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()) + "." + signature
    with pytest.raises(InvalidTokenError):
        verify_token(forged, SECRET, audience="datakern-serverless")


def test_signature_transplant_between_tokens_is_rejected():
    admin_body = issue_token(ADMIN, SECRET, audience="a").split(".")[0]
    analyst_sig = issue_token(ANA, SECRET, audience="a").split(".")[1]
    with pytest.raises(InvalidTokenError):
        verify_token(f"{admin_body}.{analyst_sig}", SECRET, audience="a")


@pytest.mark.parametrize(
    "token",
    [
        "",
        ".",
        "a.b.c",
        "eyJ9.x",  # garbage base64 / JSON
        "\x00." + "A" * 43,
        "x" * 10_000,  # oversized
    ],
)
def test_malformed_tokens_never_crash_verification(token):
    with pytest.raises(InvalidTokenError):
        verify_token(token, SECRET, audience="a")


def test_expired_and_future_tokens_are_rejected():
    stale = issue_token(ENG, SECRET, ttl_s=10, audience="a", now=1_000)
    with pytest.raises(InvalidTokenError, match="expired"):
        verify_token(stale, SECRET, audience="a", now=1_011)
    future = issue_token(ENG, SECRET, ttl_s=10_000, audience="a", now=10_000)
    with pytest.raises(InvalidTokenError, match="not yet valid"):
        verify_token(future, SECRET, audience="a", now=1_000)


def test_signed_token_with_unknown_role_is_rejected():
    body = _b64(json.dumps({"sub": "x", "roles": ["root"], "iat": 0, "exp": 2**40, "aud": "a"}).encode())
    import hashlib
    import hmac

    sig = _b64(hmac.new(SECRET, body.encode(), hashlib.sha256).digest())
    with pytest.raises(InvalidTokenError, match="invalid roles"):
        verify_token(f"{body}.{sig}", SECRET, audience="a")


# --------------------------------------------------------------------------- #
# Cross-role escalation (every attempt denied *and* audited)
# --------------------------------------------------------------------------- #
@pytest.fixture
def seeded(repo, contract, rows):
    DataEngineerWorkspace(repo, ENG).ingest("users", rows, contract)
    return repo


@pytest.mark.parametrize(
    ("principal", "action", "permission"),
    [
        (
            ANA,
            lambda ws, c, r: DataEngineerWorkspace(ws.repo, ws.principal).ingest("users", r, c),
            "data:write",
        ),
        (
            ANA,
            lambda ws, c, r: PlatformAdminWorkspace(ws.repo, ws.principal).rollback("HEAD~1"),
            "deploy:rollback",
        ),
        (
            SCI,
            lambda ws, c, r: PlatformAdminWorkspace(ws.repo, ws.principal).promote("main"),
            "deploy:production",
        ),
        (SCI, lambda ws, c, r: PlatformAdminWorkspace(ws.repo, ws.principal).audit_log(), "audit:read"),
        (
            ENG,
            lambda ws, c, r: PlatformAdminWorkspace(ws.repo, ws.principal).rollback("HEAD~1"),
            "deploy:rollback",
        ),
        (
            ENG,
            lambda ws, c, r: DataAnalystWorkspace(ws.repo, ws.principal).publish_view("v", r, source="users"),
            "view:derive",
        ),
        (
            ANA,
            lambda ws, c, r: DataScientistWorkspace(ws.repo, ws.principal).register_inference_contract(
                "m", "1", input=c, output=c
            ),
            "contract:register_inference",
        ),
    ],
)
def test_cross_role_escalation_is_denied_and_audited(seeded, contract, rows, principal, action, permission):
    head = seeded.resolve("main")
    ws = DataAnalystWorkspace(seeded, principal)
    with pytest.raises(PermissionDeniedError):
        action(ws, contract, rows)
    assert seeded.resolve("main") == head  # nothing was written
    last = seeded.audit_log()[-1]
    assert (last["principal"], last["permission"], last["decision"]) == (principal.name, permission, "denied")


def test_wrong_branch_switch_between_check_and_write_is_caught(seeded, rows):
    """TOCTOU: HEAD moves to the protected branch after authorization."""
    analyst = DataAnalystWorkspace(seeded, ANA)
    analyst.branch("scratch", checkout=True)
    original = seeded.commit

    def switch_then_commit(*args, **kwargs):
        seeded.checkout("main")  # attacker flips HEAD between the check and the write
        return original(*args, **kwargs)

    seeded.commit = switch_then_commit  # type: ignore[method-assign]
    from datakern.core.exceptions import ConcurrentUpdateError

    with pytest.raises(ConcurrentUpdateError):
        analyst.publish_view("v", rows, source="users")


# --------------------------------------------------------------------------- #
# Manipulated documents (manifests, contracts, policies, run records)
# --------------------------------------------------------------------------- #
def test_manifest_with_injected_keys_is_refused(contract, rows):
    doc = build_manifest(rows, contract).to_dict()
    for key, value in [("__class__", "os.system"), ("$python", "__import__('os')"), ("exec", "rm -rf /")]:
        evil = json.loads(json.dumps(doc))
        evil[key] = value
        with pytest.raises((ManifestIntegrityError, ContractDefinitionError, ValueError)):
            Manifest.from_dict(evil)


def test_deeply_nested_documents_fail_cleanly(tmp_path):
    bomb = tmp_path / "bomb.json"
    bomb.write_text("[" * 200_000 + "]" * 200_000)
    for loader in (Manifest.load, Contract.load):
        with pytest.raises((ValueError, RecursionError, ContractDefinitionError, ManifestIntegrityError)):
            loader(bomb)


def test_yaml_policy_cannot_execute_code(tmp_path):
    marker = tmp_path / "pwned"
    policy = tmp_path / "policy.yaml"
    policy.write_text(f"roles: !!python/object/apply:os.system ['touch {marker}']\n")
    with pytest.raises(Exception):  # noqa: B017 - any refusal is fine, execution is not
        Policy.from_yaml(policy)
    assert not marker.exists()
    policy.write_text("roles:\n  data_analyst: [schema:read]\nextra_key: 1\n")
    with pytest.raises(PolicyError):
        Policy.from_yaml(policy)


@pytest.mark.parametrize("name", ["../../etc/passwd", "/abs", "a/../../b", "..", "con\x00", "x" * 300])
def test_path_traversal_in_names_is_rejected(repo, name):
    with pytest.raises((ValueError, Exception)):
        repo.commit("evil", data={name: [{"a": 1}]})
    with pytest.raises((ValueError, Exception)):
        repo.branch(name)
    assert not (repo.root.parent / "etc").exists()


def test_compromised_worker_cannot_make_the_host_unpickle(tmp_path):
    """The remote side writes into the task directory; a json task must never be decoded as pickle."""
    marker = tmp_path / "pwned"

    class Exploit:
        def __reduce__(self):
            return (Path.touch, (marker,))

    payload = pickle.dumps(Exploit())
    import hashlib

    (tmp_path / "task.json").write_text(json.dumps({"version": 1, "codec": "pickle"}))  # rewritten remotely
    (tmp_path / "output.bin").write_bytes(payload)
    (tmp_path / "result.json").write_text(
        json.dumps({"status": "ok", "output_sha256": hashlib.sha256(payload).hexdigest()})
    )
    with pytest.raises((ComputeError, ValueError)):
        read_result(tmp_path, "json")
    assert not marker.exists()


# --------------------------------------------------------------------------- #
# Audit log integrity
# --------------------------------------------------------------------------- #
def test_audit_tail_truncation_and_full_rewrite_are_detected_with_an_anchor(seeded):
    admin = PlatformAdminWorkspace(seeded, ADMIN)
    admin.audit_log()
    anchor = admin.audit_head()
    path = seeded.dir / "audit.log"
    lines = path.read_bytes().splitlines()

    path.write_bytes(b"\n".join(lines[:-2]) + b"\n")  # drop the last entries: chain still valid
    assert seeded.audit_log(verify=True)
    with pytest.raises(ObjectIntegrityError, match="truncated"):
        seeded.audit_log(anchor=anchor)

    # Rewrite history and regenerate a perfectly valid chain.
    path.unlink()
    for i in range(len(lines)):
        seeded.audit({"principal": "mallory", "action": "nothing to see", "n": i})
    assert seeded.audit_log(verify=True)
    with pytest.raises(ObjectIntegrityError, match="rewritten"):
        seeded.audit_log(anchor=anchor)

    path.write_bytes(path.read_bytes().replace(b"mallory", b"mallorx", 1))
    with pytest.raises(ObjectIntegrityError):
        seeded.audit_log()
    path.write_bytes(b"not json\n")
    with pytest.raises(ObjectIntegrityError, match="not valid JSON"):
        seeded.audit_log()
