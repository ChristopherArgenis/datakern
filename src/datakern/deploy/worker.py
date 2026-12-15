"""Task protocol shared by every remote compute target.

A task names the function to run by *import reference* (``module`` +
``qualname``), never by pickled code, and every target resolves that
reference against an allowlist of module prefixes. Closures, lambdas and
``__main__`` functions are therefore not shippable: define pipeline nodes in
an importable module (or run them locally).

Directory protocol (container and process targets)::

    task.json    {"version": 1, "fn": {...}, "codec": "json"|"pickle", "allowed_modules": [...]}
    inputs.bin   encoded keyword arguments
    -> result.json {"status": "ok"|"error", "duration_s", "output_sha256", "error", "error_type", ...}
    -> output.bin   encoded return value

Run a task with ``python -m datakern.deploy.worker <task_dir>``.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import inspect
import json
import os
import sys
import time
import traceback
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from datakern.core.checkpoint import decode_value, encode_value
from datakern.core.exceptions import ComputeError, NotReferenceableError

PROTOCOL_VERSION = 1
ALLOWED_MODULES_ENV = "DATAKERN_ALLOWED_MODULES"


@dataclass(frozen=True)
class CallableRef:
    module: str
    qualname: str
    #: Directory that must be on ``sys.path`` for ``module`` to import.
    root: str | None = None

    def to_dict(self) -> dict[str, str]:
        return {"module": self.module, "qualname": self.qualname}

    def __str__(self) -> str:
        return f"{self.module}:{self.qualname}"


def callable_ref(fn: Callable[..., Any]) -> CallableRef:
    """Importable reference to ``fn``; raises :class:`NotReferenceableError`."""
    module_name = getattr(fn, "__module__", None)
    qualname = getattr(fn, "__qualname__", None)
    if not module_name or not qualname or not inspect.isfunction(fn):
        raise NotReferenceableError(f"{fn!r} is not a plain Python function")
    if "<locals>" in qualname or "<lambda>" in qualname:
        raise NotReferenceableError(
            f"{module_name}:{qualname} is a closure or lambda; define it at module level to run it remotely"
        )
    module = sys.modules.get(module_name)
    if module_name == "__main__":
        spec = getattr(module, "__spec__", None)
        if spec is None or not spec.name:
            raise NotReferenceableError(
                f"{qualname} lives in a script run as __main__; move it to an importable module"
            )
        module_name = spec.name
    if module is None:
        raise NotReferenceableError(f"module {module_name!r} is not imported")
    target: Any = module
    for part in qualname.split("."):
        target = getattr(target, part, None)
    if target is not fn:
        raise NotReferenceableError(f"{module_name}:{qualname} does not resolve to the same object")
    root = None
    file = getattr(module, "__file__", None)
    if file:
        path = Path(file).resolve()
        depth = module_name.count(".") + (2 if path.name == "__init__.py" else 1)
        root = str(path.parents[depth - 1])
    return CallableRef(module_name, qualname, root)


def _allowed(module: str, prefixes: Iterable[str]) -> bool:
    return any(module == p or module.startswith(p + ".") for p in prefixes if p)


def allowed_modules_from_env() -> list[str]:
    return [p.strip() for p in os.environ.get(ALLOWED_MODULES_ENV, "").split(",") if p.strip()]


def resolve_ref(ref: dict[str, Any], allowed_modules: Sequence[str]) -> Callable[..., Any]:
    """Import a function by reference, enforcing the module allowlist."""
    if not isinstance(ref, dict):
        raise ComputeError("malformed function reference")
    module_name, qualname = ref.get("module"), ref.get("qualname")
    if not isinstance(module_name, str) or not isinstance(qualname, str) or not module_name or not qualname:
        raise ComputeError("malformed function reference")
    if not _allowed(module_name, allowed_modules):
        raise ComputeError(f"module {module_name!r} is not in the allowlist")
    if any(part.startswith("_") or not part.isidentifier() for part in qualname.split(".")):
        raise ComputeError(f"refusing private or invalid name {qualname!r}")
    target: Any = importlib.import_module(module_name)
    for part in qualname.split("."):
        target = getattr(target, part)
    if not inspect.isfunction(target) or target.__module__ != module_name:
        raise ComputeError(f"{module_name}:{qualname} is not a function defined in that module")
    fn: Callable[..., Any] = target
    return fn


# --------------------------------------------------------------------------- #
# Directory protocol
# --------------------------------------------------------------------------- #
def write_task(
    task_dir: Path, ref: CallableRef, kwargs: dict[str, Any], codec: str, allowed: Sequence[str]
) -> None:
    task_dir.mkdir(parents=True, exist_ok=True)
    (task_dir / "inputs.bin").write_bytes(encode_value(kwargs, codec))
    task = {
        "version": PROTOCOL_VERSION,
        "fn": ref.to_dict(),
        "codec": codec,
        "allowed_modules": list(allowed),
    }
    (task_dir / "task.json").write_text(json.dumps(task), encoding="utf-8")


MAX_RESULT_META_BYTES = 1024 * 1024


def read_result(task_dir: Path, codec: str) -> tuple[dict[str, Any], Any]:
    """Return ``(result_meta, value)``; ``value`` is ``None`` on error.

    ``codec`` comes from the caller, never from the task directory: the remote
    side can write to that directory, and must not be able to make the host
    unpickle its output when the task asked for JSON.
    """
    try:
        raw = (task_dir / "result.json").read_bytes()
        if len(raw) > MAX_RESULT_META_BYTES:
            raise ValueError("result.json is too large")
        meta: dict[str, Any] = json.loads(raw)
        if not isinstance(meta, dict):
            raise ValueError("result.json is not an object")
    except (OSError, ValueError) as exc:
        raise ComputeError(f"task produced no readable result: {exc}") from None
    if meta.get("status") != "ok":
        return meta, None
    payload = (task_dir / "output.bin").read_bytes()
    if hashlib.sha256(payload).hexdigest() != meta.get("output_sha256"):
        raise ComputeError("task output does not match its declared hash")
    return meta, decode_value(payload, codec)


def run_task(task_dir: Path) -> int:
    """Execute a task directory. Returns a process exit code (0 even if user code raised)."""
    result: dict[str, Any]
    try:
        task = json.loads((task_dir / "task.json").read_text(encoding="utf-8"))
        if task.get("version") != PROTOCOL_VERSION:
            raise ComputeError(f"unsupported task protocol {task.get('version')!r}")
        allowed = list(task.get("allowed_modules") or []) + allowed_modules_from_env()
        fn = resolve_ref(task["fn"], allowed)
        kwargs = decode_value((task_dir / "inputs.bin").read_bytes(), task["codec"])
    except Exception as exc:
        result = {"status": "error", "error_type": type(exc).__name__, "error": str(exc), "stage": "load"}
        (task_dir / "result.json").write_text(json.dumps(result), encoding="utf-8")
        return 3
    started = time.perf_counter()
    try:
        value = fn(**kwargs)
        payload = encode_value(value, task["codec"])
    except Exception as exc:
        result = {
            "status": "error",
            "error_type": type(exc).__name__,
            "error": str(exc),
            "traceback": traceback.format_exc(),
            "duration_s": time.perf_counter() - started,
            "stage": "run",
        }
    else:
        (task_dir / "output.bin").write_bytes(payload)
        result = {
            "status": "ok",
            "duration_s": time.perf_counter() - started,
            "output_sha256": hashlib.sha256(payload).hexdigest(),
        }
    (task_dir / "result.json").write_text(json.dumps(result), encoding="utf-8")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1:
        print("usage: python -m datakern.deploy.worker <task_dir>", file=sys.stderr)
        return 2
    with contextlib.suppress(Exception):
        sys.dont_write_bytecode = True
    return run_task(Path(args[0]))


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
