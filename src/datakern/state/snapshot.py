"""Immutable dataset snapshots and the statistics used for diffs."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from datakern._canonical import canonical_json
from datakern._tabular import Records, column_names
from datakern.contracts.manifest import Manifest
from datakern.contracts.schema import Field, Schema
from datakern.contracts.types import DataType, infer_type, unify_types, unwrap_scalar
from datakern.core.exceptions import SerializationError


def infer_schema(records: Records) -> Schema:
    """Infer a permissive (non-strict) schema from records."""
    names = column_names(records)
    types: dict[str, DataType | None] = {n: None for n in names}
    nullable: dict[str, bool] = {n: False for n in names}
    for row in records:
        for name in names:
            value = unwrap_scalar(row.get(name))
            if name not in row or value is None:
                nullable[name] = True
                continue
            inferred = infer_type(value)
            current = types[name]
            types[name] = inferred if current is None else unify_types(current, inferred)
    fields = []
    for name in names:
        dtype = types[name] or DataType.JSON
        try:
            fields.append(Field(name=name, type=dtype, nullable=nullable[name]))
        except Exception:  # column names that are not valid identifiers
            fields.append(Field(name=_safe_name(name), type=dtype, nullable=nullable[name]))
    return Schema(tuple(fields), strict_mode=False)


def _safe_name(name: str) -> str:
    cleaned = "".join(c if c.isalnum() or c == "_" else "_" for c in name) or "_"
    return cleaned if not cleaned[0].isdigit() else "_" + cleaned


def compute_stats(records: Records) -> dict[str, dict[str, Any]]:
    """Per-column statistics: null count, distinct count and numeric moments."""
    stats: dict[str, dict[str, Any]] = {}
    for name in column_names(records):
        nulls = 0
        distinct: set[str] = set()
        numbers: list[float] = []
        non_finite = 0
        for row in records:
            value = unwrap_scalar(row.get(name))
            if value is None:
                nulls += 1
                continue
            try:
                distinct.add(canonical_json(value))
            except SerializationError:
                distinct.add(repr(value))
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                if isinstance(value, float) and not math.isfinite(value):
                    non_finite += 1
                else:
                    numbers.append(float(value))
        col: dict[str, Any] = {"null_count": nulls, "distinct_count": len(distinct)}
        if numbers:
            n = len(numbers)
            mean = math.fsum(numbers) / n
            variance = math.fsum((x - mean) ** 2 for x in numbers) / n
            col.update(
                {
                    "count": n,
                    "mean": mean,
                    "variance": variance,
                    "std": math.sqrt(variance),
                    "min": min(numbers),
                    "max": max(numbers),
                    "non_finite_count": non_finite,
                }
            )
        stats[name] = col
    return stats


@dataclass(frozen=True)
class Snapshot:
    """Metadata of a dataset materialized in the object store.

    ``id`` addresses the snapshot object; ``data_hash`` addresses the raw data
    and equals the ``hash_sha256`` a manifest would certify for the same rows.
    """

    id: str
    name: str
    data_hash: str
    row_count: int
    byte_size: int
    schema: Schema
    stats: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    contract: Mapping[str, str] | None = None
    manifest: Manifest | None = None

    def to_payload(self) -> dict[str, Any]:
        """Content of the snapshot object (``id`` is derived from it)."""
        return {
            "kind": "snapshot",
            "name": self.name,
            "data": self.data_hash,
            "row_count": self.row_count,
            "byte_size": self.byte_size,
            "schema": self.schema.to_dict(),
            "stats": {k: dict(v) for k, v in self.stats.items()},
            "contract": dict(self.contract) if self.contract else None,
            "manifest": self.manifest.to_dict() if self.manifest else None,
        }

    @classmethod
    def from_payload(cls, object_id: str, payload: Mapping[str, Any]) -> Snapshot:
        manifest = payload.get("manifest")
        return cls(
            id=object_id,
            name=payload["name"],
            data_hash=payload["data"],
            row_count=payload["row_count"],
            byte_size=payload["byte_size"],
            schema=Schema.from_dict(payload["schema"]),
            stats=payload.get("stats") or {},
            contract=payload.get("contract"),
            manifest=Manifest.from_dict(manifest) if manifest else None,
        )
