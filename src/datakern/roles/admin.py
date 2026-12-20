"""Platform Admin workspace: production promotion, rollback and audit."""

from __future__ import annotations

from typing import Any

from datakern.core.exceptions import StateError
from datakern.ml.registry import promotion_changes, rollback_changes
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace
from datakern.state.commit import Commit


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

    def promote_model(
        self, name: str, version: str, *, source: str, target: str = "main", reason: str | None = None
    ) -> Commit:
        """Make a staged, validated ``name@version`` from ``source`` the production version on ``target``.

        Only the model's package and the registry change on ``target``; the
        previous production version is archived and remains available for rollback.
        """
        self._require(Permission.DEPLOY_PRODUCTION, action="promote_model",
                      target=f"{name}@{version} {source}->{target}")  # fmt: skip
        data, snapshots, meta = promotion_changes(
            self.repo, name, version, source=source, target=target, by=self.principal.name, reason=reason
        )
        return self._commit(
            f"promote {name}@{version} to production" + (f" ({reason})" if reason else ""),
            data=data,
            snapshots=snapshots,
            include_staged=False,
            branch=target,
            metadata={"model_registry": meta},
        )

    def rollback_model(
        self, name: str, *, target: str = "main", to_version: str | None = None, reason: str | None = None
    ) -> Commit:
        """Restore the previous (or a given archived) production version of ``name`` on ``target``."""
        self._require(Permission.DEPLOY_ROLLBACK, action="rollback_model", target=f"{name} on {target}")
        data, meta = rollback_changes(
            self.repo, name, target=target, by=self.principal.name, to_version=to_version, reason=reason
        )
        return self._commit(
            f"rollback {name} to {meta['model']}" + (f" ({reason})" if reason else ""),
            data=data,
            include_staged=False,
            branch=target,
            deploy_permission=Permission.DEPLOY_ROLLBACK,
            metadata={"model_registry": meta},
        )

    def audit_log(
        self, *, verify: bool = True, anchor: tuple[int, str] | None = None
    ) -> list[dict[str, Any]]:
        self._require(Permission.AUDIT_READ, action="read_audit_log", target=str(self.repo.root))
        return self.repo.audit_log(verify=verify, anchor=anchor)

    def audit_head(self) -> tuple[int, str]:
        """Anchor of the audit log to store outside the repository (see ``Repository.audit_head``)."""
        self._require(Permission.AUDIT_READ, action="read_audit_head", target=str(self.repo.root))
        return self.repo.audit_head()
