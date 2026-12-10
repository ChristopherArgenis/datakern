"""Structural and statistical comparison between states."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from datakern.state.snapshot import Snapshot


@dataclass(frozen=True)
class SchemaChange:
    field: str
    kind: str  # added | removed | type_changed | nullability_changed
    before: Any = None
    after: Any = None

    def __str__(self) -> str:
        if self.kind in ("added", "removed"):
            return f"{self.kind} column {self.field!r}"
        return f"{self.field!r} {self.kind}: {self.before} -> {self.after}"


@dataclass(frozen=True)
class ColumnDrift:
    """Change of a column's statistics between two snapshots."""

    field: str
    mean_before: float | None
    mean_after: float | None
    std_before: float | None
    std_after: float | None
    null_count_before: int
    null_count_after: int
    distinct_before: int
    distinct_after: int

    @property
    def mean_delta(self) -> float | None:
        if self.mean_before is None or self.mean_after is None:
            return None
        return self.mean_after - self.mean_before

    @property
    def mean_shift_sigmas(self) -> float | None:
        """Mean shift expressed in standard deviations of the *before* state."""
        delta = self.mean_delta
        if delta is None or not self.std_before:
            return None
        return delta / self.std_before

    @property
    def variance_ratio(self) -> float | None:
        if not self.std_before or self.std_after is None:
            return None
        return (self.std_after / self.std_before) ** 2

    @property
    def cardinality_ratio(self) -> float | None:
        if not self.distinct_before:
            return None
        return self.distinct_after / self.distinct_before


@dataclass(frozen=True)
class DatasetDiff:
    name: str
    status: str  # added | removed | modified | unchanged
    before: Snapshot | None
    after: Snapshot | None
    schema_changes: tuple[SchemaChange, ...] = ()
    drift: tuple[ColumnDrift, ...] = ()

    @property
    def row_count_delta(self) -> int:
        return (self.after.row_count if self.after else 0) - (self.before.row_count if self.before else 0)

    @property
    def changed(self) -> bool:
        return self.status != "unchanged"

    def alerts(
        self,
        *,
        sigma_threshold: float = 3.0,
        variance_ratio_threshold: float = 4.0,
        cardinality_threshold: float = 0.5,
    ) -> list[str]:
        """Human-readable warnings for schema breaks and statistical shifts."""
        out = [f"{self.name}: schema {c}" for c in self.schema_changes]
        for d in self.drift:
            shift = d.mean_shift_sigmas
            if shift is not None and abs(shift) >= sigma_threshold:
                out.append(f"{self.name}.{d.field}: mean shifted {shift:+.2f} sigma")
            ratio = d.variance_ratio
            if ratio is not None and (
                ratio >= variance_ratio_threshold or ratio <= 1 / variance_ratio_threshold
            ):
                out.append(f"{self.name}.{d.field}: variance ratio {ratio:.2f}")
            card = d.cardinality_ratio
            if card is not None and abs(card - 1) >= cardinality_threshold:
                out.append(f"{self.name}.{d.field}: cardinality {d.distinct_before} -> {d.distinct_after}")
        return out

    def summary(self) -> str:
        if self.status in ("added", "removed"):
            snap = self.after or self.before
            assert snap is not None
            return f"{self.status} {self.name} ({snap.row_count} rows)"
        if self.status == "unchanged":
            return f"unchanged {self.name}"
        parts = [f"modified {self.name}: rows {self.row_count_delta:+d}"]
        parts += [f"  schema: {c}" for c in self.schema_changes]
        for d in self.drift:
            if d.mean_delta:
                parts.append(f"  {d.field}: mean {d.mean_before:.4g} -> {d.mean_after:.4g}")
        return "\n".join(parts)


@dataclass(frozen=True)
class StateDiff:
    """Difference between two commits (``base`` → ``target``)."""

    base: str | None
    target: str | None
    datasets: dict[str, DatasetDiff] = field(default_factory=dict)

    @property
    def changed(self) -> dict[str, DatasetDiff]:
        return {k: v for k, v in self.datasets.items() if v.changed}

    def alerts(self, **thresholds: Any) -> list[str]:
        return [a for d in self.changed.values() for a in d.alerts(**thresholds)]

    def summary(self) -> str:
        if not self.changed:
            return "no changes"
        return "\n".join(d.summary() for d in self.changed.values())

    def __bool__(self) -> bool:
        return bool(self.changed)


def diff_snapshots(name: str, before: Snapshot | None, after: Snapshot | None) -> DatasetDiff:
    if before is None and after is None:
        raise ValueError("at least one snapshot is required")
    if before is None:
        return DatasetDiff(name, "added", None, after)
    if after is None:
        return DatasetDiff(name, "removed", before, None)
    if before.id == after.id or (before.data_hash == after.data_hash and before.schema == after.schema):
        return DatasetDiff(name, "unchanged", before, after)
    return DatasetDiff(
        name,
        "modified",
        before,
        after,
        schema_changes=tuple(_schema_changes(before, after)),
        drift=tuple(_drift(before, after)),
    )


def _schema_changes(before: Snapshot, after: Snapshot) -> list[SchemaChange]:
    changes: list[SchemaChange] = []
    old = {f.name: f for f in before.schema.fields}
    new = {f.name: f for f in after.schema.fields}
    for name in old.keys() - new.keys():
        changes.append(SchemaChange(name, "removed", before=old[name].type.value))
    for name in new.keys() - old.keys():
        changes.append(SchemaChange(name, "added", after=new[name].type.value))
    for name in old.keys() & new.keys():
        if old[name].type != new[name].type:
            changes.append(SchemaChange(name, "type_changed", old[name].type.value, new[name].type.value))
        if old[name].nullable != new[name].nullable:
            changes.append(SchemaChange(name, "nullability_changed", old[name].nullable, new[name].nullable))
    return sorted(changes, key=lambda c: (c.field, c.kind))


def _drift(before: Snapshot, after: Snapshot) -> list[ColumnDrift]:
    out = []
    for name in sorted(before.stats.keys() & after.stats.keys()):
        b, a = before.stats[name], after.stats[name]
        out.append(
            ColumnDrift(
                field=name,
                mean_before=b.get("mean"),
                mean_after=a.get("mean"),
                std_before=b.get("std"),
                std_after=a.get("std"),
                null_count_before=b.get("null_count", 0),
                null_count_after=a.get("null_count", 0),
                distinct_before=b.get("distinct_count", 0),
                distinct_after=a.get("distinct_count", 0),
            )
        )
    return out
