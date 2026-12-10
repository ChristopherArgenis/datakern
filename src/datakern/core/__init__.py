"""Core runtime: DAG orchestration, checkpoints, scheduling and the exception hierarchy.

Only the exception hierarchy is imported eagerly: it has no dependencies and is
used by every other package (including the low-level canonical encoder).
Everything else is resolved lazily on first attribute access (PEP 562), which
keeps ``datakern.core.exceptions`` importable without import cycles.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from datakern.core.exceptions import *  # noqa: F403
from datakern.core.exceptions import __all__ as _exceptions_all

_LAZY: dict[str, str] = {
    "Checkpoint": "datakern.core.checkpoint",
    "CheckpointStore": "datakern.core.checkpoint",
    "LocalCheckpointStore": "datakern.core.checkpoint",
    "MemoryCheckpointStore": "datakern.core.checkpoint",
    "checkpoint_key": "datakern.core.checkpoint",
    "code_fingerprint": "datakern.core.checkpoint",
    "DAG": "datakern.core.dag",
    "Node": "datakern.core.dag",
    "Engine": "datakern.core.engine",
    "RunResult": "datakern.core.engine",
    "LocalRunStore": "datakern.core.runs",
    "NodeRun": "datakern.core.runs",
    "RunRecord": "datakern.core.runs",
    "ExecutionPlan": "datakern.core.scheduler",
    "LocalExecutor": "datakern.core.scheduler",
    "ThreadExecutor": "datakern.core.scheduler",
    "plan": "datakern.core.scheduler",
}

if TYPE_CHECKING:  # pragma: no cover - explicit re-exports for type checkers
    from datakern.core.checkpoint import (
        Checkpoint as Checkpoint,
    )
    from datakern.core.checkpoint import (
        CheckpointStore as CheckpointStore,
    )
    from datakern.core.checkpoint import (
        LocalCheckpointStore as LocalCheckpointStore,
    )
    from datakern.core.checkpoint import (
        MemoryCheckpointStore as MemoryCheckpointStore,
    )
    from datakern.core.checkpoint import (
        checkpoint_key as checkpoint_key,
    )
    from datakern.core.checkpoint import (
        code_fingerprint as code_fingerprint,
    )
    from datakern.core.dag import (
        DAG as DAG,
    )
    from datakern.core.dag import (
        Node as Node,
    )
    from datakern.core.engine import (
        Engine as Engine,
    )
    from datakern.core.engine import (
        RunResult as RunResult,
    )
    from datakern.core.runs import (
        LocalRunStore as LocalRunStore,
    )
    from datakern.core.runs import (
        NodeRun as NodeRun,
    )
    from datakern.core.runs import (
        RunRecord as RunRecord,
    )
    from datakern.core.scheduler import (
        ExecutionPlan as ExecutionPlan,
    )
    from datakern.core.scheduler import (
        LocalExecutor as LocalExecutor,
    )
    from datakern.core.scheduler import (
        ThreadExecutor as ThreadExecutor,
    )
    from datakern.core.scheduler import (
        plan as plan,
    )


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module 'datakern.core' has no attribute {name!r}")
    value = getattr(importlib.import_module(module), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_LAZY))


__all__ = [*_LAZY, *_exceptions_all]
