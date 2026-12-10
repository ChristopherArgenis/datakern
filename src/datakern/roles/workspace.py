"""Base class for role workspaces: a repository bound to an authorized principal."""

from __future__ import annotations

from typing import Any

from datakern._tabular import Records
from datakern.contracts.schema import Schema
from datakern.roles.rbac import Permission, Policy, Principal
from datakern.state.commit import Commit
from datakern.state.repository import Repository


class RoleWorkspace:
    """Every operation checks the principal's permissions before touching state."""

    def __init__(self, repo: Repository, principal: Principal, *, policy: Policy | None = None) -> None:
        self.repo = repo
        self.principal = principal
        self.policy = policy or Policy.default()

    def _require(self, *permissions: Permission) -> None:
        for perm in permissions:
            self.policy.check(self.principal, perm)

    def can(self, permission: Permission | str) -> bool:
        return self.policy.allows(self.principal, permission)

    # Shared read operations ------------------------------------------- #
    def datasets(self, rev: str = "HEAD") -> list[str]:
        self._require(Permission.SCHEMA_READ)
        return self.repo.datasets(rev)

    def describe(self, name: str, rev: str = "HEAD") -> Schema:
        self._require(Permission.SCHEMA_READ)
        return self.repo.snapshot(name, rev).schema

    def read(self, name: str, rev: str = "HEAD") -> Records:
        self._require(Permission.DATA_READ)
        return self.repo.read(name, rev)

    def branch(self, name: str, start: str = "HEAD", *, checkout: bool = False) -> str:
        self._require(Permission.STATE_BRANCH)
        return self.repo.branch(name, start, checkout=checkout)

    def _commit(self, message: str, **kwargs: Any) -> Commit:
        self._require(Permission.STATE_COMMIT)
        kwargs.setdefault("author", self.principal.name)
        return self.repo.commit(message, **kwargs)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(principal={self.principal.name!r}, repo={str(self.repo.root)!r})"
