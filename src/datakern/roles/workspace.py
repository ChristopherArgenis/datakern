"""Base class for role workspaces: a repository bound to an authorized principal."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from datakern._tabular import Records
from datakern.contracts.schema import Schema
from datakern.core.exceptions import PermissionDeniedError
from datakern.roles.rbac import Permission, Policy, Principal
from datakern.state.commit import Commit
from datakern.state.repository import Repository

if TYPE_CHECKING:
    from datakern.analytics.features import FeatureSet, FeatureSnapshot, Split
    from datakern.ml.packaging import ModelPackage
    from datakern.ml.registry import ModelRegistry
    from datakern.ml.serving import Predictor


class RoleWorkspace:
    """Every operation checks the principal's permissions before touching state.

    Every authorization decision (granted or denied) is written to the
    repository's hash-chained audit log. Writing to a protected branch is a
    deployment and needs a deploy permission on top of ``state:commit``.
    """

    def __init__(
        self,
        repo: Repository,
        principal: Principal,
        *,
        policy: Policy | None = None,
        audit: bool = True,
    ) -> None:
        self.repo = repo
        self.principal = principal
        self.policy = policy or Policy.default()
        self.audit_enabled = audit

    def _require(
        self, *permissions: Permission, action: str | None = None, target: str | None = None
    ) -> None:
        for perm in permissions:
            allowed = self.policy.allows(self.principal, perm)
            if self.audit_enabled:
                self.repo.audit(
                    {
                        "principal": self.principal.name,
                        "roles": sorted(r.value for r in self.principal.roles),
                        "permission": perm.value,
                        "action": action or perm.value,
                        "target": target,
                        "decision": "granted" if allowed else "denied",
                    }
                )
            if not allowed:
                raise PermissionDeniedError(
                    f"{self.principal.name} lacks permission {perm.value!r}"
                    + (f" for {action} on {target}" if action and target else ""),
                    principal=self.principal,
                    permission=perm,
                )

    def can(self, permission: Permission | str) -> bool:
        return self.policy.allows(self.principal, permission)

    # Shared read operations ------------------------------------------- #
    def datasets(self, rev: str = "HEAD") -> list[str]:
        self._require(Permission.SCHEMA_READ, action="list_datasets", target=rev)
        return self.repo.datasets(rev)

    def describe(self, name: str, rev: str = "HEAD") -> Schema:
        self._require(Permission.SCHEMA_READ, action="describe", target=name)
        return self.repo.snapshot(name, rev).schema

    def read(self, name: str, rev: str = "HEAD") -> Records:
        self._require(Permission.DATA_READ, action="read", target=name)
        return self.repo.read(name, rev)

    def branch(self, name: str, start: str = "HEAD", *, checkout: bool = False) -> str:
        self._require(Permission.STATE_BRANCH, action="branch", target=name)
        return self.repo.branch(name, start, checkout=checkout)

    def checkout(self, rev: str) -> None:
        self.repo.checkout(rev)

    def _commit(
        self,
        message: str,
        *,
        deploy_permission: Permission = Permission.DEPLOY_PRODUCTION,
        branch: str | None = None,
        **kwargs: Any,
    ) -> Commit:
        """Commit on ``branch`` (default: the checked-out branch) after the permission checks."""
        target = branch or self.repo.current_branch()
        self._require(Permission.STATE_COMMIT, action="commit", target=target)
        if self.policy.is_protected(target):
            self._require(deploy_permission, action="write_protected_branch", target=target)
        kwargs.setdefault("author", self.principal.name)
        if branch is not None:
            return self.repo.commit(message, branch=branch, **kwargs)
        return self.repo.commit(message, expected_branch=target, **kwargs)

    # Layer 2: frozen feature snapshots ------------------------------- #
    def snapshot_features(
        self,
        feature_set: FeatureSet,
        *,
        rev: str = "HEAD",
        split: Split | None = None,
        sample: float | None = None,
        sample_seed: int = 0,
        message: str | None = None,
    ) -> tuple[Commit, FeatureSnapshot]:
        """Freeze ``feature_set`` from its source at ``rev`` and commit the partitions.

        On a protected branch this is a publication and needs ``deploy:reporting``
        (or ``deploy:ingestion``); scientists freeze features on experiment branches.
        """
        from datakern.analytics.features import freeze

        self._require(Permission.FEATURE_SNAPSHOT, Permission.DATA_READ, action="snapshot_features",
                      target=feature_set.name)  # fmt: skip
        snap = freeze(self.repo, feature_set, rev=rev, split=split, sample=sample, sample_seed=sample_seed)
        deploy = self._publish_permission()
        parts = ", ".join(f"{p}={info['rows']}" for p, info in snap.metadata["partitions"].items())
        commit = self._commit(
            message or f"feature snapshot {feature_set.name}@{feature_set.version} ({parts})",
            snapshots=snap.materialize(self.repo),
            include_staged=False,
            deploy_permission=deploy,
            metadata={"feature_snapshot": snap.metadata},
        )
        return commit, snap

    def _publish_permission(self) -> Permission:
        """Deploy permission for publishing derived data on a protected branch."""
        deploy = Permission.DEPLOY_REPORTING
        if not self.can(deploy) and self.can(Permission.DEPLOY_INGESTION):
            deploy = Permission.DEPLOY_INGESTION
        return deploy

    # Layer 3: model consumption -------------------------------------- #
    def models(self, rev: str = "HEAD") -> ModelRegistry:
        """The model registry at ``rev``."""
        from datakern.ml.registry import ModelRegistry

        self._require(Permission.SCHEMA_READ, action="list_models", target=rev)
        return ModelRegistry(self.repo, rev)

    def load_model(
        self,
        name: str,
        version: str | None = None,
        *,
        stage: str | None = None,
        rev: str = "main",
        allowed_modules: tuple[str, ...] = (),
        allow_pickle: bool = False,
    ) -> ModelPackage:
        """Load a registered package (default: the production version on ``main``), hash-verified."""
        from datakern.ml.registry import ModelRegistry

        self._require(
            Permission.MODEL_INVOKE, action="load_model", target=f"{name}@{version or stage or rev}"
        )
        return ModelRegistry(self.repo, rev).load(
            name, version, stage=stage, allow_pickle=allow_pickle, allowed_modules=allowed_modules
        )

    def score_batch(
        self,
        model: ModelPackage | Predictor,
        dataset: str,
        *,
        rev: str = "HEAD",
        output: str | None = None,
        chunk_size: int = 1000,
        message: str | None = None,
    ) -> Commit:
        """Batch inference over ``dataset@rev``; commits ``predictions.<model>`` with its lineage."""
        from datakern.analytics.lazy import LazyFrame
        from datakern.ml.serving import batch_predict

        package: ModelPackage = model.package if hasattr(model, "package") else model
        self._require(Permission.DATA_READ, Permission.MODEL_INVOKE, action="score_batch",
                      target=f"{package.ref} on {dataset}")  # fmt: skip
        frame = LazyFrame.scan(self.repo, dataset, rev)
        rows = list(batch_predict(model, frame, chunk_size=chunk_size))
        target = output or f"predictions.{package.name}"
        lineage = {
            "model": package.ref,
            "fingerprint": package.fingerprint,
            "inputs": frame.sources(),
            "rows": len(rows),
        }
        return self._commit(
            message or f"batch predictions {package.ref} on {dataset} ({len(rows)} rows)",
            data={target: rows},
            include_staged=False,
            deploy_permission=self._publish_permission(),
            metadata={"predictions": lineage},
        )

    def __repr__(self) -> str:
        return f"{type(self).__name__}(principal={self.principal.name!r}, repo={str(self.repo.root)!r})"
