"""Deterministic DAG execution engine with checkpoints and run lineage.

Execution model
---------------
1. The DAG (or the subgraph a set of ``targets`` needs) is split into
   topological stages; nodes of one stage are submitted together to the
   executor, so a :class:`~datakern.core.scheduler.ThreadExecutor` runs them
   in parallel.
2. Before submitting a node, its checkpoint key is computed from its code,
   version and the hashes of its inputs. On a hit the output is restored and
   the node is not executed (``status="cached"``).
3. Every computed output is hashed and, unless disabled, checkpointed. When a
   node fails, the other nodes of its stage still finish and are
   checkpointed, a failed run record is written, and
   :class:`~datakern.core.exceptions.NodeExecutionError` is raised carrying
   the partial result. Re-running resumes from the last valid state.
"""

from __future__ import annotations

import datetime as _dt
import logging
import secrets
import time
import weakref
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from datakern._canonical import sha256_hex
from datakern.core.checkpoint import (
    Checkpoint,
    CheckpointStore,
    LocalCheckpointStore,
    checkpoint_key,
    code_fingerprint,
    decode_value,
    encode_value,
)
from datakern.core.dag import DAG, Node
from datakern.core.exceptions import CheckpointError, DAGError, NodeExecutionError
from datakern.core.runs import CACHED, COMPUTED, FAILED, SEEDED, LocalRunStore, NodeRun, RunRecord
from datakern.core.scheduler import Executor, LocalExecutor, plan

if TYPE_CHECKING:  # pragma: no cover
    from datakern.state.repository import Repository

logger = logging.getLogger("datakern.engine")


def _new_execution_id() -> str:
    token = secrets.token_hex(6)
    return f"run_{token[:8]}_{token[8:]}"


def _utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _timed(fn: Callable[..., Any]) -> Callable[..., tuple[Any, float]]:
    def wrapper(**kwargs: Any) -> tuple[Any, float]:
        started = time.perf_counter()
        value = fn(**kwargs)
        return value, time.perf_counter() - started

    return wrapper


@dataclass
class RunResult:
    execution_id: str
    dag_name: str
    outputs: dict[str, Any] = field(default_factory=dict)
    durations: dict[str, float] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)
    record: RunRecord | None = None

    def __getitem__(self, node: str) -> Any:
        return self.outputs[node]

    @property
    def cached(self) -> list[str]:
        return self.record.cached if self.record else []

    @property
    def computed(self) -> list[str]:
        return self.record.computed if self.record else list(self.order)


class Engine:
    def __init__(
        self,
        executor: Executor | None = None,
        *,
        checkpoints: CheckpointStore | None = None,
        runs: LocalRunStore | None = None,
        telemetry: Any = None,
    ) -> None:
        self.executor = executor or LocalExecutor()
        self.checkpoints = checkpoints
        self.runs = runs
        #: Anything with ``emit_event(name, **fields)`` (e.g. a TelemetryStream).
        self.telemetry = telemetry
        self._current_run: str | None = None
        # Weak keys: ids of collected functions are recycled, so never cache by id().
        self._code_hashes: weakref.WeakKeyDictionary[Any, str] = weakref.WeakKeyDictionary()

    def _emit(self, event: str, **fields: Any) -> None:
        """Publish a lifecycle event; telemetry problems never affect execution."""
        if self.telemetry is None:
            return
        try:
            self.telemetry.emit_event(event, execution_id=self._current_run, **fields)
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("telemetry emit failed: %s", exc)

    @classmethod
    def local(cls, root: str | Path, executor: Executor | None = None, **kwargs: Any) -> Engine:
        """Engine persisting checkpoints and run records under ``root``."""
        base = Path(root)
        return cls(
            executor,
            **kwargs,
            checkpoints=LocalCheckpointStore(base / "checkpoints"),
            runs=LocalRunStore(base / "runs"),
        )

    @classmethod
    def for_repository(cls, repo: Repository, executor: Executor | None = None, **kwargs: Any) -> Engine:
        """Engine storing checkpoints and runs inside a state repository (``.datakern/``)."""
        return cls.local(repo.dir, executor, **kwargs)

    # ------------------------------------------------------------------ #
    def _code_hash(self, node: Node) -> str:
        try:
            cached = self._code_hashes.get(node.fn)
        except TypeError:  # not weak-referenceable (e.g. some builtins)
            return code_fingerprint(node.fn)
        if cached is None:
            cached = self._code_hashes[node.fn] = code_fingerprint(node.fn)
        return cached

    def _identity(self, value: Any, codec: str, salt: str) -> tuple[str, bytes | None]:
        """Hash of an output and its encoded payload (``None`` if not encodable).

        Unencodable values get a unique, run-scoped hash: downstream nodes
        then never hit a checkpoint, because their inputs cannot be verified.
        """
        for candidate in (codec, "pickle" if codec == "json" else "json"):
            try:
                payload = encode_value(value, candidate)
            except CheckpointError:
                continue
            return sha256_hex(payload), payload if candidate == codec else None
        return sha256_hex(f"unhashable:{salt}".encode()), None

    def run(
        self,
        dag: DAG,
        *,
        targets: Iterable[str] | None = None,
        inputs: Mapping[str, Any] | None = None,
        execution_id: str | None = None,
        force: Iterable[str] = (),
        use_checkpoints: bool = True,
        metadata: Mapping[str, Any] | None = None,
    ) -> RunResult:
        """Execute ``dag`` (or only what ``targets`` need).

        ``inputs`` pre-seeds node outputs (those nodes are not executed).
        ``force`` recomputes the named nodes even if a checkpoint exists;
        downstream nodes are recomputed only if the forced output changed.
        ``use_checkpoints=False`` ignores existing checkpoints (new ones are
        still written).
        """
        graph = dag.subgraph(targets) if targets is not None else dag
        forced = set(force)
        unknown = forced - set(graph.nodes)
        if unknown:
            raise DAGError(f"cannot force unknown node(s) {sorted(unknown)}")
        execution_plan = plan(graph)

        exec_id = execution_id or _new_execution_id()
        record = RunRecord(exec_id, dag.name, _utc_now(), metadata=dict(metadata or {}))
        result = RunResult(exec_id, dag.name, record=record)
        hashes: dict[str, str] = {}
        for name, value in (inputs or {}).items():
            result.outputs[name] = value
            hashes[name], _ = self._identity(value, "json", f"{exec_id}:{name}")
            record.nodes[name] = NodeRun(name, SEEDED, output_hash=hashes[name])

        self._current_run = exec_id
        self._emit("run_started", dag=dag.name, nodes=len(graph), stages=len(execution_plan.stages))
        try:
            for stage in execution_plan.stages:
                self._run_stage(graph, stage, result, hashes, forced, use_checkpoints)
        finally:
            record.finished_utc = _utc_now()
            if record.status == "running":
                record.status = "succeeded"
            self._emit(
                "run_finished",
                dag=dag.name,
                status=record.status,
                computed=len(record.computed),
                cached=len(record.cached),
            )
            if self.runs is not None:
                try:
                    self.runs.save(record)
                except OSError as exc:  # pragma: no cover - disk failures
                    logger.warning("could not save run record %s: %s", exec_id, exc)
        return result

    def _run_stage(
        self,
        graph: DAG,
        stage: Iterable[str],
        result: RunResult,
        hashes: dict[str, str],
        forced: set[str],
        use_checkpoints: bool,
    ) -> None:
        record = result.record
        assert record is not None
        pending = []
        for name in stage:
            if name in result.outputs:
                continue
            node = graph[name]
            input_hashes = {dep: hashes[dep] for dep in node.depends_on}
            code_hash = self._code_hash(node)
            key = checkpoint_key(name, code_hash, node.version, input_hashes)
            run = NodeRun(name, COMPUTED, key=key, code_hash=code_hash, input_hashes=input_hashes)
            record.nodes[name] = run

            if (
                self.checkpoints is not None
                and use_checkpoints
                and node.checkpoint
                and not node.volatile
                and name not in forced
            ):
                restored = self._restore(key, node)
                if restored is not None:
                    value, cp = restored
                    result.outputs[name] = value
                    hashes[name] = run.output_hash = cp.output_hash
                    run.status = CACHED
                    result.order.append(name)
                    self._emit("node_cached", node=name, key=key)
                    continue

            kwargs = {dep: result.outputs[dep] for dep in node.depends_on}
            submit_node = getattr(self.executor, "submit_node", None)
            if submit_node is not None:  # placement-aware executor (e.g. HybridExecutor)
                future = submit_node(node, kwargs)
            else:
                future = self.executor.submit(_timed(node.fn), kwargs)
            self._emit("node_started", node=name, key=key)
            pending.append((node, run, future))

        failures: list[tuple[str, BaseException]] = []
        for node, run, future in pending:
            try:
                outcome = future.result()
                if isinstance(outcome, tuple):
                    value, duration = outcome
                else:  # TaskOutcome from a placement-aware executor
                    value, duration = outcome.value, outcome.duration_s
                    run.placement = dict(outcome.placement)
            except Exception as exc:
                run.status, run.error = FAILED, f"{type(exc).__name__}: {exc}"
                failures.append((node.name, exc))
                self._emit("node_failed", node=node.name, error=run.error)
                continue
            result.outputs[node.name] = value
            result.durations[node.name] = run.duration_s = duration
            result.order.append(node.name)
            self._emit(
                "node_finished",
                node=node.name,
                duration_s=round(duration, 6),
                target=(run.placement or {}).get("target", "local"),
            )
            output_hash, payload = self._identity(value, node.codec, f"{result.execution_id}:{node.name}")
            hashes[node.name] = run.output_hash = output_hash
            if self.checkpoints is not None and node.checkpoint and not node.volatile:
                if payload is None:
                    logger.warning("node %r: output not checkpointable with codec %r", node.name, node.codec)
                else:
                    assert run.key is not None
                    self.checkpoints.put(Checkpoint(run.key, node.name, node.codec, output_hash, payload))

        if failures:
            record.status = "failed"
            failed_node, cause = failures[0]
            raise NodeExecutionError(failed_node, cause, partial=result) from cause

    def _restore(self, key: str, node: Node) -> tuple[Any, Checkpoint] | None:
        assert self.checkpoints is not None
        cp = self.checkpoints.get(key)
        if cp is None:
            return None
        # The node decides the codec, never the stored file: a tampered header
        # must not turn a JSON node into a pickle load (arbitrary code execution).
        if cp.codec != node.codec or cp.node != node.name:
            logger.warning("discarding checkpoint %s: codec/node mismatch", key[:12])
            self.checkpoints.delete(key)
            return None
        try:
            value = decode_value(cp.payload, node.codec)
            if sha256_hex(cp.payload) != cp.output_hash:
                raise CheckpointError("output hash mismatch")
            return value, cp
        except Exception as exc:
            logger.warning("discarding unreadable checkpoint %s: %s", key[:12], exc)
            self.checkpoints.delete(key)
            return None
