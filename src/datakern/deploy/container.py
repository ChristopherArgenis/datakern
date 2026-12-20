"""Stateful / intensive compute: isolated processes and OCI containers.

Both targets speak the directory protocol of :mod:`datakern.deploy.worker`.

* :class:`ProcessTarget` runs the worker in a fresh Python interpreter
  (process isolation, no container runtime needed).
* :class:`ContainerTarget` runs it with ``docker`` or ``podman``, hardened by
  default: no network, read-only root filesystem, all capabilities dropped,
  ``no-new-privileges``, non-root user. Code is mounted read-only unless the
  image already contains it (``mount_code=False``, see the ``Dockerfile``).
"""

from __future__ import annotations

import os
import secrets
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import datakern
from datakern.core.exceptions import ComputeError, ComputeTimeoutError, RemoteExecutionError
from datakern.deploy.worker import callable_ref, read_result, write_task

DATAKERN_ROOT = str(Path(datakern.__file__).resolve().parents[1])


@dataclass
class TaskOutcome:
    value: Any
    duration_s: float
    placement: dict[str, Any] = field(default_factory=dict)


def _code_roots(ref_root: str | None) -> list[str]:
    roots = [DATAKERN_ROOT]
    if ref_root and ref_root not in roots:
        roots.append(ref_root)
    return roots


def _allowed_for(module: str, extra: Sequence[str]) -> list[str]:
    # The caller chose this exact module; the worker still enforces the list.
    return sorted({module, *extra})


def _raise_for(meta: dict[str, Any], where: str) -> None:
    if meta.get("status") == "ok":
        return
    message = f"{where}: {meta.get('error_type', 'Error')}: {meta.get('error', 'unknown error')}"
    raise RemoteExecutionError(
        message, remote_type=meta.get("error_type"), remote_traceback=meta.get("traceback")
    )


class _DirectoryTarget:
    kind = "container"

    def __init__(self, *, timeout_s: float, allowed_modules: Sequence[str], workdir: str | None) -> None:
        self.timeout_s = timeout_s
        self.allowed_modules = list(allowed_modules)
        self.workdir = workdir

    def _command(self, task_dir: Path, roots: list[str], name: str) -> tuple[list[str], dict[str, str]]:
        raise NotImplementedError

    def _on_timeout(self, name: str) -> None:
        pass

    def describe(self) -> dict[str, Any]:
        return {"target": self.kind}

    def run(self, fn: Callable[..., Any], kwargs: Mapping[str, Any], codec: str = "json") -> TaskOutcome:
        ref = callable_ref(fn)
        roots = _code_roots(ref.root)
        name = f"datakern-{secrets.token_hex(6)}"
        with tempfile.TemporaryDirectory(prefix="datakern-task-", dir=self.workdir) as tmp:
            task_dir = Path(tmp)
            os.chmod(task_dir, 0o777)  # writable by the (non-root) container user
            write_task(task_dir, ref, dict(kwargs), codec, _allowed_for(ref.module, self.allowed_modules))
            cmd, env = self._command(task_dir, roots, name)
            try:
                proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=self.timeout_s)
            except subprocess.TimeoutExpired:
                self._on_timeout(name)
                raise ComputeTimeoutError(f"{ref} exceeded {self.timeout_s}s on {self.kind}") from None
            except FileNotFoundError as exc:
                raise ComputeError(f"{self.kind} runtime not available: {exc}") from None
            if not (task_dir / "result.json").exists():
                raise ComputeError(
                    f"{self.kind} task {ref} failed (exit {proc.returncode}): {proc.stderr.strip()[-2000:]}"
                )
            meta, value = read_result(task_dir, codec)
            _raise_for(meta, f"{ref} on {self.kind}")
            return TaskOutcome(value, float(meta.get("duration_s", 0.0)), self.describe())


class ProcessTarget(_DirectoryTarget):
    """Run tasks in a fresh interpreter (``kind="container"`` semantics without a runtime)."""

    kind = "process"

    def __init__(
        self,
        *,
        python: str = sys.executable,
        timeout_s: float = 3600,
        allowed_modules: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
        workdir: str | None = None,
    ) -> None:
        super().__init__(timeout_s=timeout_s, allowed_modules=allowed_modules, workdir=workdir)
        self.python = python
        self.env = dict(env or {})

    def _command(self, task_dir: Path, roots: list[str], name: str) -> tuple[list[str], dict[str, str]]:
        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": os.pathsep.join(roots),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONHASHSEED": "0",
            **self.env,
        }
        return [self.python, "-m", "datakern.deploy.worker", str(task_dir)], env


def _default_user() -> str:
    """Run as the caller's uid/gid, but never as root (root maps to ``nobody``)."""
    if not hasattr(os, "getuid") or os.getuid() == 0:
        return "65534:65534"
    return f"{os.getuid()}:{os.getgid()}"


class ContainerTarget(_DirectoryTarget):
    kind = "container"

    def __init__(
        self,
        image: str = "python:3.12-slim",
        *,
        runtime: str = "docker",
        gpus: int | str = 0,
        memory_mb: int | None = None,
        cpus: float | None = None,
        network: str = "none",
        timeout_s: float = 3600,
        allowed_modules: Sequence[str] = (),
        mount_code: bool = True,
        python: str = "python",
        env: Mapping[str, str] | None = None,
        extra_args: Sequence[str] = (),
        workdir: str | None = None,
        user: str | None = None,
    ) -> None:
        super().__init__(timeout_s=timeout_s, allowed_modules=allowed_modules, workdir=workdir)
        self.user = user
        self.image = image
        self.runtime = runtime
        self.gpus = gpus
        self.memory_mb = memory_mb
        self.cpus = cpus
        self.network = network
        self.mount_code = mount_code
        self.python = python
        self.env = dict(env or {})
        self.extra_args = list(extra_args)

    @staticmethod
    def available(runtime: str = "docker") -> bool:
        if shutil.which(runtime) is None:
            return False
        try:
            return subprocess.run([runtime, "info"], capture_output=True, timeout=15).returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            return False

    def describe(self) -> dict[str, Any]:
        return {"target": self.kind, "image": self.image, "runtime": self.runtime, "gpus": self.gpus}

    def _command(self, task_dir: Path, roots: list[str], name: str) -> tuple[list[str], dict[str, str]]:
        cmd = [
            self.runtime, "run", "--rm", "--name", name,
            "--network", self.network,
            "--read-only", "--tmpfs", "/tmp",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", self.user or _default_user(),
            "-v", f"{task_dir}:/task:rw",
            "-e", "PYTHONDONTWRITEBYTECODE=1",
            "-e", "PYTHONHASHSEED=0",
        ]  # fmt: skip
        if self.mount_code:
            mounts = []
            for i, root in enumerate(roots):
                cmd += ["-v", f"{root}:/code/{i}:ro"]
                mounts.append(f"/code/{i}")
            cmd += ["-e", "PYTHONPATH=" + ":".join(mounts)]
        if self.memory_mb:
            cmd += ["--memory", f"{int(self.memory_mb)}m"]
        if self.cpus:
            cmd += ["--cpus", str(self.cpus)]
        if self.gpus:
            cmd += ["--gpus", str(self.gpus)]
        for key, value in self.env.items():
            cmd += ["-e", f"{key}={value}"]
        cmd += [*self.extra_args, self.image, self.python, "-m", "datakern.deploy.worker", "/task"]
        return cmd, dict(os.environ)

    def _on_timeout(self, name: str) -> None:
        subprocess.run([self.runtime, "kill", name], capture_output=True, timeout=30, check=False)
