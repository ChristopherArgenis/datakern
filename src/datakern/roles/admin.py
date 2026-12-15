"""Platform Admin workspace: production promotion, rollback and audit."""

from __future__ import annotations

from typing import Any

from datakern.core.exceptions import StateError
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace


class PlatformAdminWorkspace(RoleWorkspace):
    def promote(
        self,
        source: str,
        target: str = "main",
        *,
        require_manifests: bool = False,
        reason: str | None = None,
    ) -> str:
        """Fast-forward ``target`` (production) to ``source``.

        With ``require_manifests`` every dataset that the promotion adds or
        changes must carry a cryptographic manifest (i.e. it was ingested
        under a contract) and its manifest must still match its data.
        """
        self._require(Permission.DEPLOY_PRODUCTION, action="promote", target=f"{source}->{target}")
        if require_manifests:
            uncertified = []
            for name, change in self.repo.diff(target, source).changed.items():
                snap = change.after
                if snap is None:
                    continue
                if snap.manifest is None:
                    uncertified.append(name)
                else:
                    snap.manifest.verify(self.repo.read(name, source))
            if uncertified:
                raise StateError(f"cannot promote uncertified datasets: {sorted(uncertified)}")
        return self.repo.fast_forward(target, source, reason=reason)

    def rollback(self, to: str = "HEAD~1", *, branch: str = "main", reason: str | None = None) -> str:
        self._require(Permission.DEPLOY_ROLLBACK, action="rollback", target=f"{branch}->{to}")
        return self.repo.rollback(to, branch=branch, reason=reason)

    def audit_log(
        self, *, verify: bool = True, anchor: tuple[int, str] | None = None
    ) -> list[dict[str, Any]]:
        self._require(Permission.AUDIT_READ, action="read_audit_log", target=str(self.repo.root))
        return self.repo.audit_log(verify=verify, anchor=anchor)

    def audit_head(self) -> tuple[int, str]:
        """Anchor of the audit log to store outside the repository (see ``Repository.audit_head``)."""
        self._require(Permission.AUDIT_READ, action="read_audit_head", target=str(self.repo.root))
        return self.repo.audit_head()
