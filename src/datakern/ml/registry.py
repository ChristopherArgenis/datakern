"""Model registry: staging → production → rollback, versioned with the data (Layer 3).

The registry lives in the repository, per branch, so it is versioned, diffed
and audited like any dataset:

* ``models.<name>.<version>``: one row with the package bytes, its fingerprint
  and the validation report that admitted it (immutable once written);
* ``models.registry``: one row per ``name@version`` with its stage
  (``staging``, ``production`` or ``archived``) and stage history.

A scientist registers into ``staging`` on an experiment branch, which needs a
passing :class:`~datakern.ml.evaluation.ValidationReport` for that exact
package fingerprint. A Platform Admin promotes a version to ``production`` on
``main`` (the previous production version is archived) and can roll back to
the previous production version. The functions here compute the datasets to
commit; permission checks and commits live in the role workspaces.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from typing import Any

from datakern.core.exceptions import ModelError, ModelValidationError, PackageIntegrityError
from datakern.ml.evaluation import ValidationReport
from datakern.ml.packaging import ModelPackage, verify_package
from datakern.state.repository import Repository
from datakern.state.snapshot import Snapshot

REGISTRY_DATASET = "models.registry"
STAGING, PRODUCTION, ARCHIVED = "staging", "production", "archived"
STAGES = (STAGING, PRODUCTION, ARCHIVED)


def package_dataset(name: str, version: str) -> str:
    return f"models.{name}.{version}"


class ModelRegistry:
    """Read-only view of the registry at ``rev``."""

    def __init__(self, repo: Repository, rev: str = "HEAD") -> None:
        self.repo = repo
        self.rev = rev
        self.commit_id = repo.resolve(rev) if repo.head_commit_id() is not None else None
        self._rows: list[dict[str, Any]] = (
            [dict(r) for r in repo.read(REGISTRY_DATASET, self.commit_id)]
            if self.commit_id is not None and REGISTRY_DATASET in repo.datasets(self.commit_id)
            else []
        )

    def entries(self, name: str | None = None) -> list[dict[str, Any]]:
        rows = [r for r in self._rows if name is None or r["name"] == name]
        return sorted(rows, key=lambda r: (r["name"], r["registered_at"]))

    def names(self) -> list[str]:
        return sorted({r["name"] for r in self._rows})

    def versions(self, name: str) -> list[str]:
        return [r["version"] for r in self.entries(name)]

    def entry(self, name: str, version: str) -> dict[str, Any]:
        for r in self._rows:
            if r["name"] == name and r["version"] == version:
                return dict(r)
        raise ModelError(f"model {name}@{version} is not registered at {self.rev}")

    def production(self, name: str) -> dict[str, Any] | None:
        live = [r for r in self._rows if r["name"] == name and r["stage"] == PRODUCTION]
        return dict(live[0]) if live else None

    def resolve(self, name: str, version: str | None = None, stage: str | None = None) -> dict[str, Any]:
        """Pick an entry by version, or by stage (default: production, else latest staging)."""
        if version is not None:
            return self.entry(name, version)
        if stage is not None:
            hits = [r for r in self.entries(name) if r["stage"] == stage]
            if not hits:
                raise ModelError(f"model {name!r} has no {stage} version at {self.rev}")
            return dict(hits[-1])
        live = self.production(name)
        if live is not None:
            return live
        staged = [r for r in self.entries(name) if r["stage"] == STAGING]
        if not staged:
            raise ModelError(f"model {name!r} is not registered at {self.rev}")
        return dict(staged[-1])

    def _package_row(self, name: str, version: str) -> dict[str, Any]:
        rows = self.repo.read(package_dataset(name, version), self.commit_id or self.rev)
        if len(rows) != 1:
            raise PackageIntegrityError(f"{package_dataset(name, version)} must hold exactly one package")
        return dict(rows[0])

    def load(
        self,
        name: str,
        version: str | None = None,
        *,
        stage: str | None = None,
        allow_pickle: bool = False,
        allowed_modules: Iterable[str] = (),
    ) -> ModelPackage:
        entry = self.resolve(name, version, stage)
        row = self._package_row(name, entry["version"])
        package = ModelPackage.from_bytes(
            row["package"], allow_pickle=allow_pickle, allowed_modules=allowed_modules
        )
        if package.fingerprint != entry["fingerprint"] or row["fingerprint"] != entry["fingerprint"]:
            raise PackageIntegrityError(
                f"{name}@{entry['version']}: stored package does not match the registry"
            )
        return package

    def report(self, name: str, version: str) -> ValidationReport:
        return ValidationReport.from_dict(self._package_row(name, version)["report"])


# --------------------------------------------------------------------------- #
# Changes (to be committed by a workspace)
# --------------------------------------------------------------------------- #
def _event(stage: str, by: str, reason: str | None, **extra: Any) -> dict[str, Any]:
    return {"stage": stage, "by": by, "at": time.time(), "reason": reason, **extra}


def registration_changes(
    repo: Repository, package: ModelPackage, report: ValidationReport, *, by: str, rev: str = "HEAD"
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Datasets and commit metadata that register ``package`` in ``staging``."""
    if report.subject != package.fingerprint:
        raise ModelValidationError(
            f"the validation report is for {report.subject!r}, not for package {package.fingerprint}", report
        )
    report.raise_for_failures()
    registry = ModelRegistry(repo, rev)
    for row in registry.entries(package.name):
        if row["version"] == package.version:
            if row["fingerprint"] == package.fingerprint:
                raise ModelError(f"{package.ref} is already registered")
            raise ModelError(
                f"{package.ref} is already registered with a different package "
                f"({row['fingerprint'][:12]}); register a new version"
            )
    entry = {
        "name": package.name,
        "version": package.version,
        "fingerprint": package.fingerprint,
        "stage": STAGING,
        "run_id": package.lineage.get("run_id"),
        "report_fingerprint": report.fingerprint,
        "registered_by": by,
        "registered_at": time.time(),
        "history": [_event(STAGING, by, None)],
    }
    data = {
        package_dataset(package.name, package.version): [
            {"fingerprint": package.fingerprint, "package": package.to_bytes(), "report": report.to_dict()}
        ],
        REGISTRY_DATASET: [*registry.entries(), entry],
    }
    meta = {
        "model": package.ref,
        "stage": STAGING,
        "fingerprint": package.fingerprint,
        "report": report.fingerprint,
    }
    return data, meta


def promotion_changes(
    repo: Repository,
    name: str,
    version: str,
    *,
    source: str,
    target: str,
    by: str,
    reason: str | None = None,
) -> tuple[dict[str, Any], dict[str, Snapshot], dict[str, Any]]:
    """Registry rows and package snapshot that make ``name@version`` production on ``target``."""
    src = ModelRegistry(repo, source)
    entry = src.entry(name, version)
    manifest = verify_package(src._package_row(name, version)["package"])  # nothing is deserialized
    if manifest["fingerprint"] != entry["fingerprint"]:
        raise PackageIntegrityError(f"{name}@{version}: stored package does not match the registry")
    report = src.report(name, version)
    if (
        not report.passed
        or report.subject != entry["fingerprint"]
        or report.fingerprint != entry["report_fingerprint"]
    ):
        raise ModelValidationError(f"{name}@{version} has no passing validation report", report)
    dst = ModelRegistry(repo, target)
    rows = dst.entries()
    previous = None
    for row in rows:
        if row["name"] != name:
            continue
        if row["version"] == version and row["fingerprint"] != entry["fingerprint"]:
            raise ModelError(f"{name}@{version} exists on {target} with a different package")
        if row["stage"] == PRODUCTION and row["version"] != version:
            previous = row["version"]
            row["stage"] = ARCHIVED
            row["history"] = [*row["history"], _event(ARCHIVED, by, f"replaced by {version}")]
    current = next((r for r in rows if r["name"] == name and r["version"] == version), None)
    if current is None:
        current = {**entry, "history": list(entry["history"])}
        rows.append(current)
    if current["stage"] == PRODUCTION:
        raise ModelError(f"{name}@{version} is already in production on {target}")
    current["stage"] = PRODUCTION
    current["history"] = [*current["history"], _event(PRODUCTION, by, reason, source=source)]
    ds = package_dataset(name, version)
    snapshots = {ds: repo.snapshot(ds, source)}
    meta = {
        "model": f"{name}@{version}",
        "stage": PRODUCTION,
        "fingerprint": entry["fingerprint"],
        "previous": previous,
        "source": source,
        "reason": reason,
    }
    return {REGISTRY_DATASET: rows}, snapshots, meta


def rollback_changes(
    repo: Repository,
    name: str,
    *,
    target: str,
    by: str,
    to_version: str | None = None,
    reason: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Registry rows that restore the previous (or a given archived) production version.

    Without ``to_version`` the target is the archived version that was most
    recently in production, skipping versions that were themselves rolled
    back: repeated rollbacks walk back through history (v3 → v2 → v1) instead
    of bouncing to the version just abandoned. ``to_version`` may name any
    version that was ever in production, rolled back or not.
    """
    dst = ModelRegistry(repo, target)
    rows = dst.entries()
    live = next((r for r in rows if r["name"] == name and r["stage"] == PRODUCTION), None)
    if live is None:
        raise ModelError(f"model {name!r} has no production version on {target}")

    def last_production(row: Mapping[str, Any]) -> float:
        times = [e["at"] for e in row["history"] if e["stage"] == PRODUCTION]
        return max(times) if times else -1.0

    def rolled_back(row: Mapping[str, Any]) -> bool:
        archived = [e for e in row["history"] if e["stage"] == ARCHIVED]
        return bool(archived) and bool(archived[-1].get("rolled_back"))

    candidates = [r for r in rows if r["name"] == name and r["stage"] == ARCHIVED and last_production(r) >= 0]
    if to_version is not None:
        candidates = [r for r in candidates if r["version"] == to_version]
        if not candidates:
            raise ModelError(f"{name}@{to_version} was never in production on {target}")
    else:
        candidates = [r for r in candidates if not rolled_back(r)]
    if not candidates:
        raise ModelError(f"model {name!r} has no earlier production version to roll back to")
    back = max(candidates, key=last_production)
    live["stage"] = ARCHIVED
    live["history"] = [
        *live["history"],
        _event(ARCHIVED, by, reason or f"rolled back to {back['version']}", rolled_back=True),
    ]
    back["stage"] = PRODUCTION
    back["history"] = [*back["history"], _event(PRODUCTION, by, reason, rollback_from=live["version"])]
    meta = {
        "model": f"{name}@{back['version']}",
        "stage": PRODUCTION,
        "rollback_from": live["version"],
        "fingerprint": back["fingerprint"],
        "reason": reason,
    }
    return {REGISTRY_DATASET: rows}, meta


__all__ = [
    "ARCHIVED",
    "PRODUCTION",
    "REGISTRY_DATASET",
    "STAGING",
    "ModelRegistry",
    "package_dataset",
    "promotion_changes",
    "registration_changes",
    "rollback_changes",
]
