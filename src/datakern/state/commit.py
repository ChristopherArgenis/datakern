"""Commit objects: immutable points in the history of a set of datasets."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Commit:
    """A commit maps dataset names to snapshot ids and links to its parents."""

    id: str
    tree: Mapping[str, str]
    parents: tuple[str, ...]
    message: str
    author: str
    timestamp_utc: str
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def short_id(self) -> str:
        return self.id[:12]

    @property
    def parent(self) -> str | None:
        return self.parents[0] if self.parents else None

    def to_payload(self) -> dict[str, Any]:
        return {
            "kind": "commit",
            "tree": dict(sorted(self.tree.items())),
            "parents": list(self.parents),
            "message": self.message,
            "author": self.author,
            "timestamp_utc": self.timestamp_utc,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_payload(cls, object_id: str, payload: Mapping[str, Any]) -> Commit:
        return cls(
            id=object_id,
            tree=dict(payload["tree"]),
            parents=tuple(payload["parents"]),
            message=payload["message"],
            author=payload["author"],
            timestamp_utc=payload["timestamp_utc"],
            metadata=dict(payload.get("metadata") or {}),
        )

    def __str__(self) -> str:
        return f"{self.short_id} {self.message}"
