"""Experiment tracking: isolated training runs with granular lineage (Layer 3).

A :class:`Run` records, for one training attempt:

* hyper-parameters (immutable once logged) and their fingerprint;
* metrics, with their full per-step history;
* every input it read, as ``dataset@snapshot`` or as a frozen feature snapshot;
* the environment: Python, platform, datakern and the versions of the packages
  the training depends on;
* the fingerprint of the training code;
* small artifacts (bytes or JSON) addressed by SHA-256.

Runs are committed to the dataset ``runs.<experiment>`` (artifacts to
``artifacts.<experiment>``) on an experiment branch, never on a protected one:
production only changes through promotion.
"""

from __future__ import annotations

import hashlib
import itertools
import math
import platform
import random
import secrets
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib import metadata as importlib_metadata
from typing import Any

from datakern._canonical import fingerprint
from datakern.core.exceptions import ModelError

RUNS_PREFIX = "runs."
ARTIFACTS_PREFIX = "artifacts."
RUNNING, COMPLETED, FAILED = "running", "completed", "failed"
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024

_JSONScalar = (str, int, float, bool, type(None))


def runs_dataset(experiment: str) -> str:
    return RUNS_PREFIX + experiment


def artifacts_dataset(experiment: str) -> str:
    return ARTIFACTS_PREFIX + experiment


def _check_experiment(name: str) -> str:
    if not isinstance(name, str) or not name or len(name) > 100:
        raise ModelError(f"invalid experiment name {name!r}")
    if not all(c.isalnum() or c in "_-." for c in name) or not name[0].isalnum():
        raise ModelError(f"invalid experiment name {name!r}: use letters, digits, '_', '-', '.'")
    return name


# --------------------------------------------------------------------------- #
# Environment and code
# --------------------------------------------------------------------------- #
def capture_environment(packages: Iterable[str] = ()) -> dict[str, Any]:
    """Interpreter, platform and the installed versions of ``packages`` (None when absent)."""
    from datakern.__version__ import __version__

    versions: dict[str, str | None] = {}
    for name in sorted(set(packages)):
        try:
            versions[name] = importlib_metadata.version(name)
        except importlib_metadata.PackageNotFoundError:
            versions[name] = None
    return {
        "python": platform.python_version(),
        "implementation": sys.implementation.name,
        "platform": f"{platform.system()}-{platform.machine()}",
        "datakern": __version__,
        "packages": versions,
    }


def code_identity(fn: Callable[..., Any]) -> dict[str, str]:
    from datakern.core.checkpoint import code_fingerprint

    return {
        "module": getattr(fn, "__module__", "?"),
        "qualname": getattr(fn, "__qualname__", repr(fn)),
        "sha256": code_fingerprint(fn),
    }


def _plain(value: Any, what: str) -> Any:
    """Params and tags must be JSON data (so runs compare and serialize canonically)."""
    if isinstance(value, float) and not math.isfinite(value):
        raise ModelError(f"{what}: non-finite float {value!r}")
    if isinstance(value, _JSONScalar):
        return value
    if isinstance(value, (list, tuple)):
        return [_plain(v, what) for v in value]
    if isinstance(value, Mapping):
        if not all(isinstance(k, str) for k in value):
            raise ModelError(f"{what}: mapping keys must be strings")
        return {k: _plain(v, what) for k, v in value.items()}
    raise ModelError(f"{what}: {type(value).__name__} is not JSON data")


# --------------------------------------------------------------------------- #
# Records
# --------------------------------------------------------------------------- #
@dataclass
class RunRecord:
    run_id: str
    experiment: str
    status: str = RUNNING
    params: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, float] = field(default_factory=dict)
    history: dict[str, list[list[float]]] = field(default_factory=dict)
    inputs: list[dict[str, Any]] = field(default_factory=list)
    environment: dict[str, Any] = field(default_factory=dict)
    code: dict[str, str] | None = None
    tags: dict[str, Any] = field(default_factory=dict)
    artifacts: dict[str, str] = field(default_factory=dict)
    seed: int | None = None
    started_at: float = 0.0
    ended_at: float | None = None
    error: str | None = None
    author: str | None = None

    @property
    def params_fingerprint(self) -> str:
        return fingerprint(self.params)

    @property
    def duration_s(self) -> float | None:
        return None if self.ended_at is None else round(self.ended_at - self.started_at, 6)

    def to_row(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "experiment": self.experiment,
            "status": self.status,
            "params": self.params,
            "params_fingerprint": self.params_fingerprint,
            "metrics": self.metrics,
            "history": self.history,
            "inputs": self.inputs,
            "environment": self.environment,
            "code": self.code,
            "tags": self.tags,
            "artifacts": self.artifacts,
            "seed": self.seed,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "error": self.error,
            "author": self.author,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> RunRecord:
        names = cls.__dataclass_fields__
        return cls(**{k: v for k, v in row.items() if k in names})

    def lineage(self) -> dict[str, Any]:
        """What a model package records about the run that produced it."""
        return {
            "run_id": self.run_id,
            "experiment": self.experiment,
            "params": self.params,
            "params_fingerprint": self.params_fingerprint,
            "metrics": self.metrics,
            "inputs": self.inputs,
            "code": self.code,
            "seed": self.seed,
        }


# --------------------------------------------------------------------------- #
# Run
# --------------------------------------------------------------------------- #
Reader = Callable[[str, str], tuple[list[dict[str, Any]], str]]
Committer = Callable[["RunRecord", list[dict[str, Any]]], Any]


class Run:
    """A training run; use it as a context manager.

    On a clean exit the run is committed as ``completed``; if the block raises,
    it is committed as ``failed`` with the error and the exception propagates.
    """

    def __init__(
        self,
        experiment: str,
        *,
        reader: Reader,
        committer: Committer,
        params: Mapping[str, Any] | None = None,
        packages: Iterable[str] = (),
        seed: int | None = None,
        tags: Mapping[str, Any] | None = None,
        author: str | None = None,
    ) -> None:
        self.record = RunRecord(
            run_id=f"run-{secrets.token_hex(6)}",
            experiment=_check_experiment(experiment),
            environment=capture_environment(packages),
            seed=seed,
            author=author,
        )
        self._reader, self._committer = reader, committer
        self._artifacts: list[dict[str, Any]] = []
        self._steps: dict[str, int] = {}
        self.commit: Any = None
        self._closed = False
        self._rng: random.Random | None = None
        if params:
            self.log_params(params)
        for k, v in (tags or {}).items():
            self.set_tag(k, v)

    # ---------------------------------------------------------------- #
    @property
    def run_id(self) -> str:
        return self.record.run_id

    @property
    def params(self) -> dict[str, Any]:
        return dict(self.record.params)

    @property
    def metrics(self) -> dict[str, float]:
        return dict(self.record.metrics)

    def rng(self) -> random.Random:
        """The run's random generator, seeded with its seed (0 when none was given).

        Every call returns the same generator, so successive draws continue
        one reproducible stream instead of restarting it.
        """
        if self._rng is None:
            self._rng = random.Random(self.record.seed or 0)
        return self._rng

    def _open(self) -> None:
        if self._closed:
            raise ModelError(f"run {self.run_id} is already closed")

    def log_param(self, name: str, value: Any) -> None:
        self._open()
        if not isinstance(name, str) or not name:
            raise ModelError("param names must be non-empty strings")
        plain = _plain(value, f"param {name!r}")
        if name in self.record.params and self.record.params[name] != plain:
            raise ModelError(
                f"param {name!r} already logged as {self.record.params[name]!r}; params are immutable"
            )
        self.record.params[name] = plain

    def log_params(self, params: Mapping[str, Any]) -> None:
        for k in sorted(params):
            self.log_param(k, params[k])

    def log_metric(self, name: str, value: float, *, step: int | None = None) -> None:
        self._open()
        if not isinstance(name, str) or not name:
            raise ModelError("metric names must be non-empty strings")
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ModelError(f"metric {name!r}: {value!r} is not a finite number")
        if step is None:
            step = self._steps.get(name, -1) + 1
        elif step <= self._steps.get(name, -1):
            raise ModelError(f"metric {name!r}: step {step} is not after step {self._steps[name]}")
        self._steps[name] = step
        self.record.history.setdefault(name, []).append([step, float(value)])
        self.record.metrics[name] = float(value)

    def log_metrics(self, metrics: Mapping[str, float], *, step: int | None = None) -> None:
        for k in sorted(metrics):
            self.log_metric(k, metrics[k], step=step)

    def set_tag(self, name: str, value: Any) -> None:
        self._open()
        self.record.tags[name] = _plain(value, f"tag {name!r}")

    def log_code(self, fn: Callable[..., Any]) -> None:
        self._open()
        self.record.code = code_identity(fn)

    def use_dataset(self, name: str, rev: str = "HEAD") -> list[dict[str, Any]]:
        """Read a dataset and record its exact snapshot as an input of this run."""
        self._open()
        rows, snapshot_id = self._reader(name, rev)
        self._add_input({"dataset": name, "snapshot": snapshot_id})
        return rows

    def use_features(self, snapshot: Any, partition: str | None = None) -> list[dict[str, Any]]:
        """Use a frozen feature snapshot (or one partition) and record it as an input."""
        self._open()
        meta = snapshot.metadata
        entry: dict[str, Any] = {
            "features": meta["feature_set"],
            "version": meta["version"],
            "fingerprint": meta["fingerprint"],
            "source": meta["source"],
        }
        if partition is None:
            rows = [r for part in snapshot.partitions.values() for r in part]
        else:
            if partition not in snapshot.partitions:
                raise ModelError(f"feature snapshot {meta['feature_set']!r} has no partition {partition!r}")
            rows = list(snapshot.partitions[partition])
            entry["partition"] = partition
            entry["data_hash"] = meta["partitions"][partition]["data_hash"]
        self._add_input(entry)
        return [dict(r) for r in rows]

    def _add_input(self, entry: dict[str, Any]) -> None:
        if entry not in self.record.inputs:
            self.record.inputs.append(entry)

    def log_artifact(self, name: str, data: bytes | Any) -> str:
        """Store a small artifact (bytes, or JSON data) and return its SHA-256."""
        self._open()
        if not isinstance(name, str) or not name or len(name) > 200:
            raise ModelError("artifact names must be non-empty strings (max 200 chars)")
        if name in self.record.artifacts:
            raise ModelError(f"artifact {name!r} already logged in this run")
        if isinstance(data, (bytes, bytearray)):
            content: bytes = bytes(data)
            kind = "bytes"
        else:
            import json

            content = json.dumps(
                _plain(data, f"artifact {name!r}"), sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
            kind = "json"
        if len(content) > MAX_ARTIFACT_BYTES:
            raise ModelError(f"artifact {name!r} is larger than {MAX_ARTIFACT_BYTES} bytes")
        digest = hashlib.sha256(content).hexdigest()
        self.record.artifacts[name] = digest
        self._artifacts.append(
            {"run_id": self.run_id, "name": name, "kind": kind, "sha256": digest, "content": content}
        )
        return digest

    # ---------------------------------------------------------------- #
    def finish(self, status: str = COMPLETED, error: str | None = None) -> Any:
        self._open()
        self.record.status = status
        self.record.error = error
        self.record.ended_at = time.time()
        self._closed = True
        self.commit = self._committer(self.record, self._artifacts)
        return self.commit

    def __enter__(self) -> Run:
        self.record.started_at = time.time()
        return self

    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        if self._closed:
            return
        if exc is None:
            self.finish(COMPLETED)
        else:
            self.finish(FAILED, f"{type(exc).__name__}: {exc}")

    def __repr__(self) -> str:
        return f"Run({self.record.experiment!r}, {self.run_id}, {self.record.status})"


# --------------------------------------------------------------------------- #
# Hyper-parameter search spaces
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Uniform:
    low: float
    high: float

    def sample(self, rng: random.Random) -> float:
        return rng.uniform(self.low, self.high)


@dataclass(frozen=True)
class LogUniform:
    low: float
    high: float

    def __post_init__(self) -> None:
        if self.low <= 0 or self.high <= self.low:
            raise ModelError("LogUniform needs 0 < low < high")

    def sample(self, rng: random.Random) -> float:
        return math.exp(rng.uniform(math.log(self.low), math.log(self.high)))


@dataclass(frozen=True)
class IntUniform:
    low: int
    high: int  # inclusive

    def sample(self, rng: random.Random) -> int:
        return rng.randint(self.low, self.high)


def grid(space: Mapping[str, Sequence[Any]]) -> list[dict[str, Any]]:
    """Every combination, in a deterministic order (keys sorted, values as given)."""
    keys = sorted(space)
    for k in keys:
        if isinstance(space[k], (str, bytes)) or not isinstance(space[k], Sequence) or not space[k]:
            raise ModelError(f"grid dimension {k!r} must be a non-empty list of values")
    return [dict(zip(keys, combo, strict=True)) for combo in itertools.product(*(space[k] for k in keys))]


def random_search(space: Mapping[str, Any], n: int, *, seed: int = 0) -> list[dict[str, Any]]:
    """``n`` deterministic samples; a list is a choice, otherwise a distribution."""
    if n < 1:
        raise ModelError("random_search needs n >= 1")
    rng = random.Random(seed)
    out = []
    for _ in range(n):
        params: dict[str, Any] = {}
        for k in sorted(space):
            dim = space[k]
            if isinstance(dim, (list, tuple)):
                params[k] = rng.choice(list(dim))
            elif hasattr(dim, "sample"):
                params[k] = dim.sample(rng)
            else:
                params[k] = dim
        out.append(params)
    return out


@dataclass
class SweepResult:
    experiment: str
    objective: str
    mode: str
    runs: list[RunRecord]

    @property
    def completed(self) -> list[RunRecord]:
        return [r for r in self.runs if r.status == COMPLETED and self.objective in r.metrics]

    @property
    def best(self) -> RunRecord:
        candidates = self.completed
        if not candidates:
            raise ModelError(f"no completed run of {self.experiment!r} reported {self.objective!r}")
        return best_run(candidates, self.objective, self.mode)

    def table(self) -> list[dict[str, Any]]:
        rows = [
            {
                "run_id": r.run_id,
                "status": r.status,
                **r.params,
                self.objective: r.metrics.get(self.objective),
            }
            for r in self.runs
        ]
        sign = -1.0 if self.mode == "max" else 1.0
        return sorted(rows, key=lambda r: (r[self.objective] is None, sign * (r[self.objective] or 0.0)))


def best_run(runs: Iterable[RunRecord], objective: str, mode: str = "max") -> RunRecord:
    if mode not in ("max", "min"):
        raise ModelError("mode must be 'max' or 'min'")
    candidates = [r for r in runs if r.status == COMPLETED and objective in r.metrics]
    if not candidates:
        raise ModelError(f"no completed run reported {objective!r}")
    # Ties go to the earliest run, so the choice is deterministic.
    ordered = sorted(candidates, key=lambda r: r.started_at)
    pick = max if mode == "max" else min
    return pick(ordered, key=lambda r: r.metrics[objective])


__all__ = [
    "COMPLETED",
    "FAILED",
    "IntUniform",
    "LogUniform",
    "Run",
    "RunRecord",
    "SweepResult",
    "Uniform",
    "artifacts_dataset",
    "best_run",
    "capture_environment",
    "code_identity",
    "grid",
    "random_search",
    "runs_dataset",
]
