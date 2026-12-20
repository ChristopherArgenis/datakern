"""Exception hierarchy for datakern.

Every error raised intentionally by datakern derives from :class:`DatakernError`,
so callers can catch the whole family with a single ``except`` clause.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    from datakern.contracts.validator import ValidationReport


class DatakernError(Exception):
    """Base class for every datakern error."""


# --------------------------------------------------------------------------- #
# Serialization
# --------------------------------------------------------------------------- #
class SerializationError(DatakernError, TypeError):
    """A value cannot be canonically serialized (and therefore hashed)."""


# --------------------------------------------------------------------------- #
# Contracts & manifests
# --------------------------------------------------------------------------- #
class ContractError(DatakernError):
    """Base class for data-contract errors."""


class ContractDefinitionError(ContractError, ValueError):
    """A contract, schema or field definition is malformed."""


class ContractViolationError(ContractError):
    """Data does not satisfy a contract."""

    def __init__(self, message: str, report: ValidationReport | None = None) -> None:
        super().__init__(message)
        self.report = report


class ManifestIntegrityError(ContractError):
    """A manifest does not match the data or was tampered with."""


# --------------------------------------------------------------------------- #
# Git-like state
# --------------------------------------------------------------------------- #
class StateError(DatakernError):
    """Base class for state-repository errors."""


class RepositoryNotFoundError(StateError, FileNotFoundError):
    """No datakern repository exists at (or above) the given path."""


class ObjectNotFoundError(StateError, KeyError):
    """An object id is unknown to the object store."""


class ObjectIntegrityError(StateError):
    """A stored object's content does not match its content address."""


class RefNotFoundError(StateError, KeyError):
    """A branch, commit id or revision expression cannot be resolved."""


class RefExistsError(StateError):
    """A branch with that name already exists."""


class DirtyStateError(StateError):
    """The operation requires an empty staging area."""


class NothingToCommitError(StateError):
    """A commit would not change the tree."""


class ConcurrentUpdateError(StateError):
    """A reference was moved by another writer during an update."""


class LockTimeoutError(StateError, TimeoutError):
    """The repository lock could not be acquired in time."""


# --------------------------------------------------------------------------- #
# Governance
# --------------------------------------------------------------------------- #
class PermissionDeniedError(DatakernError, PermissionError):
    """The acting principal lacks a required permission."""

    def __init__(self, message: str, *, principal: Any = None, permission: Any = None) -> None:
        super().__init__(message)
        self.principal = principal
        self.permission = permission


class PolicyError(DatakernError, ValueError):
    """An RBAC policy definition is malformed."""


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
class DAGError(DatakernError):
    """A pipeline graph is malformed."""


class CycleError(DAGError):
    """The pipeline graph contains a cycle."""


class NodeExecutionError(DAGError):
    """A pipeline node raised while executing."""

    def __init__(self, node: str, cause: BaseException, *, partial: Any = None) -> None:
        super().__init__(f"node {node!r} failed: {cause!r}")
        self.node = node
        self.cause = cause
        #: The :class:`~datakern.core.engine.RunResult` of the nodes that did finish.
        self.partial = partial


class ComputeError(DatakernError):
    """A compute target failed to run a task (infrastructure, not user code)."""


class NotReferenceableError(ComputeError):
    """A callable cannot be shipped to a remote target (not importable by name)."""


class ComputeTimeoutError(ComputeError, TimeoutError):
    """A remote task exceeded its time limit."""


class RemoteExecutionError(ComputeError):
    """User code raised inside a remote target."""

    def __init__(self, message: str, *, remote_type: str | None = None, remote_traceback: str | None = None):
        super().__init__(message)
        self.remote_type = remote_type
        self.remote_traceback = remote_traceback


class CheckpointError(DAGError):
    """A node output cannot be checkpointed or a checkpoint is unusable."""


# --------------------------------------------------------------------------- #
# Analytics (Layer 2)
# --------------------------------------------------------------------------- #
class AnalyticsError(DatakernError):
    """Base class for transformation, metric and feature-snapshot errors."""


class ExpressionError(AnalyticsError, ValueError):
    """An expression or query plan is invalid, or failed on a value."""


class MetricDefinitionError(AnalyticsError, ValueError):
    """A metric definition is malformed or conflicts with a registered one."""


class FeatureSnapshotError(AnalyticsError):
    """A feature snapshot is malformed, missing or not reproducible."""


class ModelError(DatakernError):
    """Base class for training, packaging, registry and serving errors (Layer 3)."""


class ModelValidationError(ModelError):
    """A model failed its pre-registration validation gate."""

    def __init__(self, message: str, report: Any = None) -> None:
        super().__init__(message)
        self.report = report


class PackageIntegrityError(ModelError):
    """A model package is malformed or does not match its recorded hashes."""


class ServingError(ModelError):
    """A prediction request could not be served."""


__all__ = [
    "AnalyticsError",
    "CheckpointError",
    "ComputeError",
    "ComputeTimeoutError",
    "NotReferenceableError",
    "RemoteExecutionError",
    "ConcurrentUpdateError",
    "ContractDefinitionError",
    "ContractError",
    "ContractViolationError",
    "CycleError",
    "DAGError",
    "DatakernError",
    "DirtyStateError",
    "ExpressionError",
    "FeatureSnapshotError",
    "ModelError",
    "ModelValidationError",
    "PackageIntegrityError",
    "ServingError",
    "LockTimeoutError",
    "ManifestIntegrityError",
    "MetricDefinitionError",
    "NodeExecutionError",
    "NothingToCommitError",
    "ObjectIntegrityError",
    "ObjectNotFoundError",
    "PermissionDeniedError",
    "PolicyError",
    "RefExistsError",
    "RefNotFoundError",
    "RepositoryNotFoundError",
    "SerializationError",
    "StateError",
]
