"""datakern — the modular data kernel & meta-framework.

Single entry point::

    import datakern as dk

    contract = dk.Contract.define("cnt_users", "1.0.0", [
        {"name": "user_id", "type": "string", "unique": True},
        {"name": "sessions", "type": "int32", "min": 0},
    ])
    dk.validate(rows, contract).raise_for_violations()
    manifest = dk.build_manifest(rows, contract, upstream_sources=["raw_events"])

    dk.init(".")                                 # Git-like state repository
    dk.commit("ingest users", data={"users": rows}, contracts={"users": contract})
    dk.branch("exp_feature_v2", checkout=True)
    print(dk.diff("main", "exp_feature_v2").summary())
    dk.rollback("HEAD~1", branch="main")
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from datakern.__version__ import __version__
from datakern.contracts import (
    CONTRACT_SCHEMA_URI,
    Contract,
    DatasetInfo,
    DataType,
    Field,
    Lineage,
    Manifest,
    Schema,
    ValidationReport,
    Violation,
    build_manifest,
    enforce,
    validate,
    validate_io,
)
from datakern.core import DAG, Engine, RunResult
from datakern.core.exceptions import (
    ContractDefinitionError,
    ContractViolationError,
    DatakernError,
    ManifestIntegrityError,
    PermissionDeniedError,
    StateError,
)
from datakern.roles import (
    DataAnalystWorkspace,
    DataEngineerWorkspace,
    DataScientistWorkspace,
    Permission,
    PlatformAdminWorkspace,
    Policy,
    Principal,
    Role,
    acting_as,
    requires,
)
from datakern.state import Commit, Repository, Snapshot, StateDiff

# --------------------------------------------------------------------------- #
# Module-level state API bound to an "active" repository.
# --------------------------------------------------------------------------- #
_active: Repository | None = None
_active_guard = threading.Lock()


def init(path: str | Path = ".", **kwargs: Any) -> Repository:
    """Create (or open) a repository at ``path`` and make it the active one."""
    global _active
    repo = Repository.init(path, **kwargs)
    with _active_guard:
        _active = repo
    return repo


def open_repo(path: str | Path = ".", **kwargs: Any) -> Repository:
    """Open an existing repository (searching upwards) and make it active."""
    global _active
    repo = Repository.discover(path, **kwargs)
    with _active_guard:
        _active = repo
    return repo


def repo() -> Repository:
    """The active repository; discovered from the working directory if unset."""
    global _active
    with _active_guard:
        if _active is None:
            _active = Repository.discover(".")
        return _active


def commit(
    message: str,
    *,
    data: Mapping[str, Any] | None = None,
    contracts: Mapping[str, Contract] | None = None,
    **kwargs: Any,
) -> Commit:
    return repo().commit(message, data=data, contracts=contracts, **kwargs)


def branch(name: str, start: str = "HEAD", *, checkout: bool = False) -> str:
    """Fork the state at ``start`` into branch ``name`` (production lineage is untouched)."""
    return repo().branch(name, start, checkout=checkout)


def checkout(rev: str, *, force: bool = False) -> None:
    repo().checkout(rev, force=force)


def diff(base: str | None = "HEAD~1", target: str = "HEAD") -> StateDiff:
    return repo().diff(base, target)


def log(rev: str = "HEAD", *, limit: int | None = None) -> list[Commit]:
    return repo().log(rev, limit=limit)


def read(name: str, rev: str = "HEAD") -> list[dict[str, Any]]:
    return repo().read(name, rev)


def run(dag: DAG, **kwargs: Any) -> RunResult:
    """Run ``dag`` with checkpoints and lineage stored in the active repository."""
    engine: Engine = repo().engine(kwargs.pop("executor", None), telemetry=kwargs.pop("telemetry", None))
    return engine.run(dag, **kwargs)


def rollback(to: str = "HEAD~1", *, branch: str | None = None, reason: str | None = None) -> str:
    return repo().rollback(to, branch=branch, reason=reason)


__all__ = [
    "CONTRACT_SCHEMA_URI",
    "DAG",
    "Commit",
    "Contract",
    "ContractDefinitionError",
    "ContractViolationError",
    "DataAnalystWorkspace",
    "DataEngineerWorkspace",
    "DataScientistWorkspace",
    "DataType",
    "DatakernError",
    "DatasetInfo",
    "Engine",
    "Field",
    "Lineage",
    "Manifest",
    "ManifestIntegrityError",
    "Permission",
    "PermissionDeniedError",
    "PlatformAdminWorkspace",
    "Policy",
    "Principal",
    "Repository",
    "Role",
    "RunResult",
    "Schema",
    "Snapshot",
    "StateDiff",
    "StateError",
    "ValidationReport",
    "Violation",
    "__version__",
    "acting_as",
    "branch",
    "build_manifest",
    "checkout",
    "commit",
    "diff",
    "enforce",
    "init",
    "log",
    "open_repo",
    "read",
    "repo",
    "requires",
    "rollback",
    "run",
    "validate",
    "validate_io",
]
