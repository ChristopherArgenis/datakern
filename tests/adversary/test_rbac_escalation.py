"""Privilege-escalation attempts against RBAC (spec section 6)."""

from __future__ import annotations

import threading

import pytest

from datakern import Permission, PermissionDeniedError, Policy, Principal, Role, acting_as, requires
from datakern.core.exceptions import PolicyError

pytestmark = pytest.mark.adversary

analyst = Principal("mallory", [Role.DATA_ANALYST])


@requires(Permission.POLICY_MANAGE)
def change_policy() -> str:
    return "changed"


def test_principal_roles_are_immutable():
    with pytest.raises(AttributeError):
        analyst.roles = frozenset({Role.PLATFORM_ADMIN})  # type: ignore[misc]
    with pytest.raises(AttributeError):
        analyst.roles.add(Role.PLATFORM_ADMIN)  # type: ignore[attr-defined]


def test_crafted_policy_documents_cannot_widen_access():
    for doc in (
        {"roles": {"data_analyst": {"permissions": ["policy:*"]}}},
        {"roles": {"data_analyst": {"permissions": "policy:manage,audit:read"}}},
        {"roles": {"Data_Analyst ": ["*"]}},
        {"roles": ["data_analyst"]},
    ):
        with pytest.raises(PolicyError):
            Policy.from_dict(doc)


def test_ambient_principal_does_not_leak_across_threads():
    results: dict[str, str] = {}

    def attacker() -> None:
        try:
            change_policy()
            results["attacker"] = "escalated"
        except PermissionDeniedError:
            results["attacker"] = "denied"

    with acting_as(Principal("root", [Role.PLATFORM_ADMIN])):
        assert change_policy() == "changed"
        t = threading.Thread(target=attacker)
        t.start()
        t.join()
    assert results["attacker"] == "denied"


def test_permissive_custom_policy_cannot_be_injected_by_nested_context():
    lax = Policy({"data_analyst": ["*"]})
    with acting_as(analyst):
        with pytest.raises(PermissionDeniedError):
            change_policy()
        # Explicitly installing a policy is an administrative action done in code,
        # and it is scoped to the block: it does not persist afterwards.
        with acting_as(analyst, policy=lax):
            assert change_policy() == "changed"
        with pytest.raises(PermissionDeniedError):
            change_policy()
