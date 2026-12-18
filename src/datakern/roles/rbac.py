"""Role-based access control integrated into the pipeline.

Deny by default: an action is allowed only if the acting principal holds a
role whose policy grants the permission. Unknown roles or permissions in a
policy file are rejected instead of being ignored, so a typo can never widen
access silently.
"""

from __future__ import annotations

import contextlib
import contextvars
import functools
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, TypeVar

from datakern.core.exceptions import PermissionDeniedError, PolicyError


class Role(str, Enum):
    DATA_ENGINEER = "data_engineer"
    DATA_ANALYST = "data_analyst"
    DATA_SCIENTIST = "data_scientist"
    PLATFORM_ADMIN = "platform_admin"


class Permission(str, Enum):
    # Schemas & contracts
    SCHEMA_READ = "schema:read"
    CONTRACT_CREATE = "contract:create"
    CONTRACT_MUTATE = "contract:mutate"
    CONTRACT_REGISTER_INFERENCE = "contract:register_inference"
    DDL_MANAGE = "ddl:manage"
    VIEW_DERIVE = "view:derive"
    METRIC_DEFINE = "metric:define"
    FEATURE_SNAPSHOT = "feature:snapshot"
    # Data & state
    DATA_READ = "data:read"
    DATA_WRITE = "data:write"
    STATE_COMMIT = "state:commit"
    STATE_BRANCH = "state:branch"
    # Compute
    COMPUTE_INTERACTIVE = "compute:interactive"
    COMPUTE_DISTRIBUTED = "compute:distributed"
    COMPUTE_SERVERLESS = "compute:serverless"
    MODEL_TRAIN = "model:train"
    MODEL_TUNE = "model:tune"
    MODEL_INVOKE = "model:invoke"
    # Observability
    TELEMETRY_READ = "telemetry:read"
    # Deployment
    DEPLOY_INGESTION = "deploy:ingestion"
    DEPLOY_REPORTING = "deploy:reporting"
    MODEL_REGISTER_STAGING = "model:register_staging"
    DEPLOY_PRODUCTION = "deploy:production"
    DEPLOY_ROLLBACK = "deploy:rollback"
    # Platform
    POLICY_MANAGE = "policy:manage"
    AUDIT_READ = "audit:read"
    QUOTA_MANAGE = "quota:manage"


P = Permission

#: Branches whose history is production: writing to them needs a deploy permission.
DEFAULT_PROTECTED_BRANCHES: tuple[str, ...] = ("main",)

#: Default grants, mirroring the RBAC table of the specification (section 4).
DEFAULT_GRANTS: dict[Role, frozenset[Permission]] = {
    Role.DATA_ENGINEER: frozenset(
        {
            P.SCHEMA_READ,
            P.CONTRACT_CREATE,
            P.CONTRACT_MUTATE,
            P.DDL_MANAGE,
            P.DATA_READ,
            P.DATA_WRITE,
            P.STATE_COMMIT,
            P.STATE_BRANCH,
            P.COMPUTE_INTERACTIVE,
            P.COMPUTE_DISTRIBUTED,
            P.COMPUTE_SERVERLESS,
            P.TELEMETRY_READ,
            P.DEPLOY_INGESTION,
            P.METRIC_DEFINE,
            P.FEATURE_SNAPSHOT,
            P.MODEL_INVOKE,
        }
    ),
    Role.DATA_ANALYST: frozenset(
        {
            P.SCHEMA_READ,
            P.VIEW_DERIVE,
            P.DATA_READ,
            P.STATE_COMMIT,
            P.STATE_BRANCH,
            P.COMPUTE_INTERACTIVE,
            P.TELEMETRY_READ,
            P.DEPLOY_REPORTING,
            P.METRIC_DEFINE,
            P.FEATURE_SNAPSHOT,
            P.MODEL_INVOKE,
        }
    ),
    Role.DATA_SCIENTIST: frozenset(
        {
            P.SCHEMA_READ,
            P.DATA_READ,
            P.CONTRACT_REGISTER_INFERENCE,
            P.STATE_COMMIT,
            P.STATE_BRANCH,
            P.COMPUTE_INTERACTIVE,
            P.MODEL_TRAIN,
            P.MODEL_TUNE,
            P.COMPUTE_SERVERLESS,
            P.TELEMETRY_READ,
            P.MODEL_REGISTER_STAGING,
            P.FEATURE_SNAPSHOT,
            P.MODEL_INVOKE,
        }
    ),
    Role.PLATFORM_ADMIN: frozenset(Permission),
}


def _coerce_role(value: Any) -> Role:
    try:
        return value if isinstance(value, Role) else Role(value)
    except ValueError:
        raise PolicyError(f"unknown role {value!r}") from None


def _coerce_permission(value: Any) -> Permission:
    try:
        return value if isinstance(value, Permission) else Permission(value)
    except ValueError:
        raise PolicyError(f"unknown permission {value!r}") from None


@dataclass(frozen=True)
class Principal:
    """An identity acting on the platform."""

    name: str
    roles: frozenset[Role]

    def __init__(self, name: str, roles: Iterable[Role | str]) -> None:
        if not isinstance(name, str) or not name:
            raise PolicyError("principal name must be a non-empty string")
        if isinstance(roles, (str, Role)):
            roles = [roles]
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "roles", frozenset(_coerce_role(r) for r in roles))


class Policy:
    """Immutable mapping of roles to granted permissions."""

    def __init__(
        self,
        grants: Mapping[Role, Iterable[Permission]] | Mapping[str, Iterable[str]],
        *,
        protected_branches: Iterable[str] = DEFAULT_PROTECTED_BRANCHES,
    ) -> None:
        if isinstance(protected_branches, str):
            raise PolicyError("protected_branches must be a list of branch names")
        self.protected_branches = frozenset(protected_branches)
        built: dict[Role, frozenset[Permission]] = {}
        for role, perms in grants.items():
            if isinstance(perms, str):
                perms = [perms]
            values = list(perms)
            if "*" in values:
                built[_coerce_role(role)] = frozenset(Permission)
            else:
                built[_coerce_role(role)] = frozenset(_coerce_permission(p) for p in values)
        self._grants = built

    @classmethod
    def default(cls) -> Policy:
        return cls(DEFAULT_GRANTS)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Policy:
        """Build from ``{"roles": {role: {"permissions": [...]}}}`` or ``{role: [...]}``."""
        if not isinstance(data, Mapping):
            raise PolicyError("policy must be a mapping")
        unknown = set(data) - {"roles", "protected_branches"} if "roles" in data else set()
        if unknown:
            raise PolicyError(f"unknown policy keys: {sorted(unknown)}")
        protected = (
            data.get("protected_branches", DEFAULT_PROTECTED_BRANCHES)
            if "roles" in data
            else (DEFAULT_PROTECTED_BRANCHES)
        )
        if not isinstance(protected, (list, tuple)) or not all(isinstance(b, str) for b in protected):
            raise PolicyError("protected_branches must be a list of branch names")
        roles = data.get("roles", data)
        if not isinstance(roles, Mapping):
            raise PolicyError("policy.roles must be a mapping")
        grants: dict[Role | str, Iterable[Permission | str]] = {}
        for role, spec in roles.items():
            if isinstance(spec, Mapping):
                spec = spec.get("permissions", [])
            if not isinstance(spec, (list, tuple, set, frozenset)):
                raise PolicyError(f"permissions for {role!r} must be a list")
            grants[role] = spec
        return cls(grants, protected_branches=protected)

    @classmethod
    def from_yaml(cls, path: str | Path) -> Policy:
        try:
            import yaml
        except ImportError as exc:  # pragma: no cover - pyyaml is a base dependency
            raise PolicyError("reading YAML policies requires pyyaml") from exc
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return cls.from_dict(data or {})

    def permissions_for(self, principal: Principal) -> frozenset[Permission]:
        out: set[Permission] = set()
        for role in principal.roles:
            out |= self._grants.get(role, frozenset())
        return frozenset(out)

    def allows(self, principal: Principal | None, permission: Permission | str) -> bool:
        if principal is None:
            return False
        return _coerce_permission(permission) in self.permissions_for(principal)

    def check(self, principal: Principal | None, permission: Permission | str) -> None:
        perm = _coerce_permission(permission)
        if not self.allows(principal, perm):
            who = principal.name if principal else "anonymous"
            raise PermissionDeniedError(
                f"{who} lacks permission {perm.value!r}", principal=principal, permission=perm
            )

    def is_protected(self, branch: str | None) -> bool:
        return branch is not None and branch in self.protected_branches

    def to_dict(self) -> dict[str, Any]:
        return {
            "protected_branches": sorted(self.protected_branches),
            "roles": {
                role.value: {"permissions": sorted(p.value for p in perms)}
                for role, perms in sorted(self._grants.items(), key=lambda kv: kv[0].value)
            },
        }


# --------------------------------------------------------------------------- #
# Ambient principal
# --------------------------------------------------------------------------- #
_current_principal: contextvars.ContextVar[Principal | None] = contextvars.ContextVar(
    "datakern_principal", default=None
)
_active_policy: contextvars.ContextVar[Policy | None] = contextvars.ContextVar(
    "datakern_policy", default=None
)


def current_principal() -> Principal | None:
    return _current_principal.get()


def active_policy() -> Policy:
    return _active_policy.get() or Policy.default()


@contextlib.contextmanager
def acting_as(principal: Principal, *, policy: Policy | None = None) -> Iterator[Principal]:
    """Run a block on behalf of ``principal`` (thread- and asyncio-safe)."""
    if not isinstance(principal, Principal):
        raise TypeError("acting_as expects a Principal")
    token = _current_principal.set(principal)
    policy_token = _active_policy.set(policy) if policy is not None else None
    try:
        yield principal
    finally:
        if policy_token is not None:
            _active_policy.reset(policy_token)
        _current_principal.reset(token)


F = TypeVar("F", bound=Callable[..., Any])


def requires(*permissions: Permission | str) -> Callable[[F], F]:
    """Decorator: the ambient principal must hold every listed permission."""
    perms = tuple(_coerce_permission(p) for p in permissions)

    def decorator(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            policy = active_policy()
            principal = current_principal()
            for perm in perms:
                policy.check(principal, perm)
            return fn(*args, **kwargs)

        wrapper.__datakern_permissions__ = perms  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    return decorator
