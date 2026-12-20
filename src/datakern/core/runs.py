"""Execution records: the lineage of every pipeline run.

A :class:`RunRecord` lists, per node, the checkpoint key, the hashes of the
inputs it consumed and of the output it produced, and whether the output was
computed or restored from a checkpoint. Chaining output hashes to input
hashes gives cell-level lineage across the whole DAG.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from datakern._canonical import fingerprint

COMPUTED = "computed"
CACHED = "cached"
SEEDED = "seeded"
FAILED = "failed"
SKIPPED = "skipped"

_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")


@dataclass
class NodeRun:
    node: str
    status: str
    key: str | None = None
    code_hash: str | None = None
    input_hashes: dict[str, str] = field(default_factory=dict)
    output_hash: str | None = None
    duration_s: float = 0.0
    error: str | None = None
    placement: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "node": self.node,
            "status": self.status,
            "key": self.key,
            "code_hash": self.code_hash,
            "input_hashes": dict(sorted(self.input_hashes.items())),
            "output_hash": self.output_hash,
            "duration_s": round(self.duration_s, 6),
            "error": self.error,
            "placement": self.placement,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> NodeRun:
        return cls(
            node=data["node"],
            status=data["status"],
            key=data.get("key"),
            code_hash=data.get("code_hash"),
            input_hashes=dict(data.get("input_hashes") or {}),
            output_hash=data.get("output_hash"),
            duration_s=float(data.get("duration_s", 0.0)),
            error=data.get("error"),
            placement=data.get("placement"),
        )


@dataclass
class RunRecord:
    execution_id: str
    dag_name: str
    started_utc: str
    finished_utc: str | None = None
    status: str = "running"  # running | succeeded | failed
    nodes: dict[str, NodeRun] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def computed(self) -> list[str]:
        return [n for n, r in self.nodes.items() if r.status == COMPUTED]

    @property
    def cached(self) -> list[str]:
        return [n for n, r in self.nodes.items() if r.status == CACHED]

    def lineage_of(self, node: str) -> dict[str, Any]:
        """Upstream lineage tree of ``node`` with the hashes that flowed through it."""
        run = self.nodes[node]
        return {
            "node": node,
            "output_hash": run.output_hash,
            "inputs": [self.lineage_of(dep) for dep in sorted(run.input_hashes) if dep in self.nodes],
        }

    def to_dict(self) -> dict[str, Any]:
        body = {
            "execution_id": self.execution_id,
            "dag_name": self.dag_name,
            "started_utc": self.started_utc,
            "finished_utc": self.finished_utc,
            "status": self.status,
            "nodes": [r.to_dict() for r in self.nodes.values()],
            "metadata": self.metadata,
        }
        body["record_sha256"] = fingerprint(body)
        return body

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> RunRecord:
        return cls(
            execution_id=data["execution_id"],
            dag_name=data["dag_name"],
            started_utc=data["started_utc"],
            finished_utc=data.get("finished_utc"),
            status=data.get("status", "unknown"),
            nodes={n["node"]: NodeRun.from_dict(n) for n in data.get("nodes", [])},
            metadata=dict(data.get("metadata") or {}),
        )


class LocalRunStore:
    """Stores run records as ``<root>/<execution_id>.json``."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, execution_id: str) -> Path:
        if not _RUN_ID_RE.match(execution_id):
            raise ValueError(f"invalid execution id {execution_id!r}")
        return self.root / f"{execution_id}.json"

    def save(self, record: RunRecord) -> Path:
        path = self._path(record.execution_id)
        fd, tmp = tempfile.mkstemp(dir=self.root, prefix=".tmp-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(record.to_dict(), fh, indent=2, sort_keys=True)
            os.replace(tmp, path)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp)
            raise
        return path

    def load(self, execution_id: str) -> RunRecord:
        return RunRecord.from_dict(json.loads(self._path(execution_id).read_text(encoding="utf-8")))

    def __iter__(self) -> Iterator[RunRecord]:
        records = []
        for path in self.root.glob("*.json"):
            with contextlib.suppress(ValueError, KeyError):
                records.append(RunRecord.from_dict(json.loads(path.read_text(encoding="utf-8"))))
        yield from sorted(records, key=lambda r: r.started_utc)
