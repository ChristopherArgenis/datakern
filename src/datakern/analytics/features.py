"""Frozen, reproducible feature snapshots (Layer 2).

A :class:`FeatureSet` declares how features are derived from a source
dataset: row-level expressions, or aggregations per entity::

    churn_features = FeatureSet(
        name="churn", version="1.0.0", source="events", entity="user_id",
        features={
            "sessions": count_rows(),
            "spend": col("amount").sum(),
            "last_seen": col("ts").max(),
        },
        label="churned",                       # optional: a column (or aggregate) to predict
    )

:func:`freeze` evaluates it against an immutable snapshot of the source and
assigns every entity to a partition **deterministically**:

* ``hash_split({"train": 0.8, "test": 0.2}, seed=7)``: a keyed SHA-256 of the
  entity id decides the partition. The same entity always lands in the same
  partition, whatever the row order and even after new entities arrive, so
  there is no leakage between rebuilds.
* ``range_split("signup_date", {"train": (None, "2024-07-01"), "test": ("2024-07-01", None)})``:
  ordered cut-offs (lower bound inclusive, upper exclusive) for temporal splits.

Optional ``sample`` keeps a deterministic hash-based fraction of entities.
The result carries sampling metadata (seed, method, fractions requested and
realized, rows per partition, label distribution, source snapshot ids, plan
and definition fingerprints). Committed, the partitions become datasets
``features.<name>.<partition>`` plus ``features.<name>.meta``; with a
contract each partition is certified with a manifest. :func:`verify`
recomputes a committed snapshot from its recorded inputs and checks that
every partition is byte-for-byte identical.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from datakern._canonical import canonical_json, dataset_digest, fingerprint
from datakern._tabular import Records
from datakern.analytics.expr import Alias, Col, Expr, as_named, expr_from_dict
from datakern.analytics.lazy import LazyFrame
from datakern.contracts.schema import Contract
from datakern.core.exceptions import ExpressionError, FeatureSnapshotError

if TYPE_CHECKING:
    from datakern.state.repository import Repository
    from datakern.state.snapshot import Snapshot

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_PART_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
_SEMVER_RE = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
_MAX_LABEL_CLASSES = 50


def dataset_name(feature_set: str, partition: str) -> str:
    return f"features.{feature_set}.{partition}"


def meta_name(feature_set: str) -> str:
    return f"features.{feature_set}.meta"


def _strip_alias(expr: Expr) -> Expr:
    while isinstance(expr, Alias):
        expr = expr.expr
    return expr


# --------------------------------------------------------------------------- #
# Definition
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, eq=False)
class FeatureSet:
    """Declarative recipe for a feature table keyed by ``entity``."""

    name: str
    version: str
    source: str
    entity: str
    features: Any  # Mapping[str, Expr] | Sequence[Expr] -> normalized to tuple[(name, Expr)]
    label: str | Expr | None = None
    filter: Expr | None = None
    contract: Contract | None = None
    description: str | None = None
    _label: tuple[str, Expr] | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _NAME_RE.match(self.name):
            raise FeatureSnapshotError(f"invalid feature set name {self.name!r}: use lower_snake_case")
        if not isinstance(self.version, str) or not _SEMVER_RE.match(self.version):
            raise FeatureSnapshotError(f"feature set {self.name}: version must be MAJOR.MINOR.PATCH")
        if not isinstance(self.entity, str) or not self.entity:
            raise FeatureSnapshotError(f"feature set {self.name}: entity column is required")
        try:
            pairs = (
                as_named((), **dict(self.features))
                if isinstance(self.features, Mapping)
                else as_named(self.features)
            )
            label = None
            if self.label is not None:
                label = as_named([self.label])[0]
        except ExpressionError as exc:
            raise FeatureSnapshotError(f"feature set {self.name}: {exc}") from exc
        if not pairs:
            raise FeatureSnapshotError(f"feature set {self.name}: declare at least one feature")
        names = [n for n, _ in pairs] + ([label[0]] if label else [])
        if self.entity in names or len(set(names)) != len(names):
            raise FeatureSnapshotError(
                f"feature set {self.name}: feature, label and entity names must differ"
            )
        aggregated = {e.is_aggregate for _, e in pairs} | ({label[1].is_aggregate} if label else set())
        if len(aggregated) != 1:
            raise FeatureSnapshotError(
                f"feature set {self.name}: mix of aggregated and row-level features; "
                "either aggregate everything per entity or nothing"
            )
        if self.filter is not None and self.filter.is_aggregate:
            raise FeatureSnapshotError(f"feature set {self.name}: the filter cannot aggregate")
        # Canonical form: names live in the pair, never in an outer alias.
        object.__setattr__(self, "features", tuple((n, _strip_alias(e)) for n, e in pairs))
        object.__setattr__(self, "_label", None if label is None else (label[0], _strip_alias(label[1])))

    @property
    def feature_names(self) -> list[str]:
        return [n for n, _ in self.features]

    @property
    def label_name(self) -> str | None:
        return None if self._label is None else self._label[0]

    @property
    def aggregated(self) -> bool:
        return bool(self.features[0][1].is_aggregate)

    def definition(self) -> dict[str, Any]:
        label = self._label
        return {
            "name": self.name,
            "version": self.version,
            "source": self.source,
            "entity": self.entity,
            "features": [[n, e.to_dict()] for n, e in self.features],
            "label": None if label is None else [label[0], label[1].to_dict()],
            "filter": None if self.filter is None else self.filter.to_dict(),
            "contract": None if self.contract is None else self.contract.fingerprint,
        }

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.definition())

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], *, contract: Contract | None = None) -> FeatureSet:
        """Rebuild from :meth:`definition` output (the contract is passed separately)."""
        label = data.get("label")
        return cls(
            name=data["name"],
            version=data["version"],
            source=data["source"],
            entity=data["entity"],
            features={n: expr_from_dict(e) for n, e in data["features"]},
            label=None if label is None else expr_from_dict(label[1]).alias(label[0]),
            filter=None if data.get("filter") is None else expr_from_dict(data["filter"]),
            contract=contract,
        )

    def query(self, source: LazyFrame) -> LazyFrame:
        """The lazy query producing one row per entity: entity, features, label."""
        label = self._label
        outputs = [*self.features, *([label] if label else [])]
        lf = source if self.filter is None else source.filter(self.filter)
        try:
            if self.aggregated:
                return lf.group_by(self.entity).agg(*(e.alias(n) for n, e in outputs))
            return lf.select(Col(self.entity), *(e.alias(n) for n, e in outputs))
        except ExpressionError as exc:
            raise FeatureSnapshotError(f"feature set {self.name} on {self.source}: {exc}") from exc


# --------------------------------------------------------------------------- #
# Partitioning
# --------------------------------------------------------------------------- #
def _unit(seed: int, salt: str, value: Any) -> float:
    """Deterministic pseudo-uniform number in [0, 1) for ``value``."""
    digest = hashlib.sha256(f"{seed}\x00{salt}\x00{canonical_json(value)}".encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


@dataclass(frozen=True)
class Split:
    """How entities are assigned to partitions (see :func:`hash_split` and :func:`range_split`)."""

    method: str
    fractions: Mapping[str, float] = field(default_factory=dict)
    seed: int = 0
    column: str | None = None
    bounds: Mapping[str, tuple[Any, Any]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        names = list(self.fractions) if self.method == "hash" else list(self.bounds)
        if self.method not in ("hash", "range") or not names:
            raise FeatureSnapshotError(
                "a split is hash_split(...) or range_split(...) with at least one partition"
            )
        for name in names:
            if not _PART_RE.match(name):
                raise FeatureSnapshotError(f"invalid partition name {name!r}: use lower_snake_case")
        if self.method == "hash":
            if any(not isinstance(f, (int, float)) or f <= 0 for f in self.fractions.values()):
                raise FeatureSnapshotError("partition fractions must be positive numbers")
            if not math.isclose(math.fsum(self.fractions.values()), 1.0, abs_tol=1e-9):
                raise FeatureSnapshotError(
                    f"partition fractions must add up to 1, got {dict(self.fractions)}"
                )

    @property
    def partitions(self) -> list[str]:
        return list(self.fractions) if self.method == "hash" else list(self.bounds)

    def to_dict(self) -> dict[str, Any]:
        # Partition order is meaningful (cumulative intervals), so it is stored as a list.
        if self.method == "hash":
            return {
                "method": "hash",
                "fractions": [[k, v] for k, v in self.fractions.items()],
                "seed": self.seed,
            }
        return {
            "method": "range",
            "column": self.column,
            "bounds": [[k, list(v)] for k, v in self.bounds.items()],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Split:
        if data.get("method") == "hash":
            return hash_split({k: v for k, v in data["fractions"]}, seed=data["seed"])
        if data.get("method") == "range":
            return range_split(data["column"], {k: (v[0], v[1]) for k, v in data["bounds"]})
        raise FeatureSnapshotError(f"unknown split {data!r}")

    def assign(self, row: Mapping[str, Any], entity: str) -> str | None:
        if self.method == "hash":
            u = _unit(self.seed, "partition", row[entity])
            acc = 0.0
            names = self.partitions
            for name in names:
                acc += self.fractions[name]
                if u < acc:
                    return name
            return names[-1]  # rounding: the last partition closes the interval
        assert self.column is not None
        value = row.get(self.column)
        if value is None:
            return None
        for name, (low, high) in self.bounds.items():
            try:
                if (low is None or value >= low) and (high is None or value < high):
                    return name
            except TypeError as exc:
                raise FeatureSnapshotError(f"cannot compare {value!r} with the bounds of {name!r}") from exc
        return None


def hash_split(fractions: Mapping[str, float], *, seed: int = 0) -> Split:
    return Split("hash", dict(fractions), seed)


def range_split(column: str, bounds: Mapping[str, tuple[Any, Any]]) -> Split:
    return Split("range", column=column, bounds={k: tuple(v) for k, v in bounds.items()})


# --------------------------------------------------------------------------- #
# Snapshots
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class FeatureSnapshot:
    """Partitions of a feature set plus the metadata needed to reproduce them."""

    feature_set: FeatureSet
    partitions: Mapping[str, Records]
    metadata: Mapping[str, Any]

    def __getitem__(self, partition: str) -> Records:
        return list(self.partitions[partition])

    def frame(self, partition: str) -> LazyFrame:
        return LazyFrame.from_records(self.partitions[partition])

    def materialize(self, repo: Repository) -> dict[str, Snapshot]:
        """Write the partitions (certified when the set has a contract) and the metadata row."""
        source = self.metadata["source"]
        upstream = [f"{source['dataset']}@{source['snapshot']}"]
        snaps: dict[str, Snapshot] = {}
        for part, rows in self.partitions.items():
            name = dataset_name(self.feature_set.name, part)
            snaps[name] = repo.materialize(
                name,
                rows,
                contract=self.feature_set.contract,
                upstream_sources=upstream,
                execution_id=f"features_{self.metadata['fingerprint'][:16]}",
            )
        meta = [
            {
                "feature_set": self.feature_set.name,
                "version": self.feature_set.version,
                "fingerprint": self.metadata["fingerprint"],
                "metadata": json.dumps(self.metadata, sort_keys=True, separators=(",", ":")),
                "definition": json.dumps(
                    self.feature_set.definition(), sort_keys=True, separators=(",", ":")
                ),
                "contract": "" if self.feature_set.contract is None else self.feature_set.contract.to_json(),
            }
        ]
        snaps[meta_name(self.feature_set.name)] = repo.materialize(meta_name(self.feature_set.name), meta)
        return snaps


def _label_summary(rows: Records, label: str | None) -> dict[str, Any] | None:
    if label is None:
        return None
    values = [r.get(label) for r in rows]
    present = [v for v in values if v is not None]
    numeric = [float(v) for v in present if isinstance(v, (int, float)) and not isinstance(v, bool)]
    summary: dict[str, Any] = {"nulls": len(values) - len(present)}
    if present and len(numeric) == len(present) and len({*present}) > _MAX_LABEL_CLASSES:
        mean = math.fsum(numeric) / len(numeric)
        summary["mean"] = mean
        summary["min"], summary["max"] = min(numeric), max(numeric)
        return summary
    counts: dict[str, int] = {}
    for v in present:
        key = canonical_json(v)
        counts[key] = counts.get(key, 0) + 1
    if len(counts) <= _MAX_LABEL_CLASSES:
        summary["counts"] = dict(sorted(counts.items()))
    return summary


def freeze(
    repo: Repository,
    feature_set: FeatureSet,
    *,
    rev: str = "HEAD",
    split: Split | None = None,
    sample: float | None = None,
    sample_seed: int = 0,
) -> FeatureSnapshot:
    """Compute a feature snapshot from ``feature_set.source`` as of ``rev`` (nothing is written)."""
    split = split or hash_split({"all": 1.0})
    if sample is not None and not 0 < sample <= 1:
        raise FeatureSnapshotError("sample must be a fraction in (0, 1]")
    source = LazyFrame.scan(repo, feature_set.source, rev)
    plan = feature_set.query(source)
    rows = plan.collect()

    entity = feature_set.entity
    seen: set[str] = set()
    for row in rows:
        key = row.get(entity)
        if key is None:
            raise FeatureSnapshotError(f"feature set {feature_set.name}: null entity {entity!r}")
        ck = canonical_json(key)
        if ck in seen:
            raise FeatureSnapshotError(
                f"feature set {feature_set.name}: entity {key!r} appears twice; "
                "aggregate per entity or filter duplicates"
            )
        seen.add(ck)
    if split.method == "range" and split.column not in plan.columns:
        raise FeatureSnapshotError(f"range split column {split.column!r} is not an output of the feature set")

    kept = rows if sample is None else [r for r in rows if _unit(sample_seed, "sample", r[entity]) < sample]
    partitions: dict[str, Records] = {p: [] for p in split.partitions}
    unassigned = 0
    for row in kept:
        part = split.assign(row, entity)
        if part is None:
            unassigned += 1
        else:
            partitions[part].append(row)

    total = len(kept)
    per_partition = {}
    for part, part_rows in partitions.items():
        digest, _ = dataset_digest(part_rows)
        per_partition[part] = {
            "rows": len(part_rows),
            "fraction": (len(part_rows) / total) if total else 0.0,
            "data_hash": digest,
            "label": _label_summary(part_rows, feature_set.label_name),
        }
    sources = plan.sources()
    metadata = {
        "feature_set": feature_set.name,
        "version": feature_set.version,
        "fingerprint": feature_set.fingerprint,
        "plan_fingerprint": plan.fingerprint,
        "source": sources[0],
        "entity": entity,
        "features": feature_set.feature_names,
        "label": feature_set.label_name,
        "split": split.to_dict(),
        "sample": None if sample is None else {"fraction": sample, "seed": sample_seed, "method": "hash"},
        "rows": {"source_entities": len(rows), "sampled": total, "unassigned": unassigned},
        "partitions": per_partition,
    }
    return FeatureSnapshot(feature_set, partitions, metadata)


def load(repo: Repository, name: str, rev: str = "HEAD") -> FeatureSnapshot:
    """Read a committed feature snapshot (partitions + metadata) at ``rev``."""
    meta_ds = meta_name(name)
    if meta_ds not in repo.datasets(rev):
        raise FeatureSnapshotError(f"no feature snapshot {name!r} at {rev}")
    row = repo.read(meta_ds, rev)[0]
    metadata = json.loads(row["metadata"])
    contract = Contract.from_json(row["contract"]) if row.get("contract") else None
    feature_set = FeatureSet.from_dict(json.loads(row["definition"]), contract=contract)
    order = Split.from_dict(metadata["split"]).partitions
    partitions = {p: repo.read(dataset_name(name, p), rev) for p in order}
    return FeatureSnapshot(feature_set, partitions, metadata)


def verify(repo: Repository, name: str, rev: str = "HEAD") -> dict[str, Any]:
    """Rebuild a committed snapshot from its recorded inputs; raise unless it is identical.

    Returns the verified metadata. Checks the stored partitions against their
    recorded hashes, then recomputes everything from the pinned source
    snapshot with the stored definition, split and sampling parameters.
    """
    stored = load(repo, name, rev)
    meta = stored.metadata
    if stored.feature_set.fingerprint != meta["fingerprint"]:
        raise FeatureSnapshotError(f"{name}: stored definition does not match its fingerprint")
    for part, info in meta["partitions"].items():
        digest, _ = dataset_digest(stored.partitions[part])
        if digest != info["data_hash"]:
            raise FeatureSnapshotError(f"{name}.{part}: data does not match the recorded hash")

    split = Split.from_dict(meta["split"])
    sample = meta["sample"]
    source = meta["source"]
    pinned = _PinnedRepo(repo, source["dataset"], source["snapshot"])
    rebuilt = freeze(
        pinned,  # type: ignore[arg-type]
        stored.feature_set,
        split=split,
        sample=None if sample is None else sample["fraction"],
        sample_seed=0 if sample is None else sample["seed"],
    )
    for part, info in meta["partitions"].items():
        got = rebuilt.metadata["partitions"].get(part, {}).get("data_hash")
        if got != info["data_hash"]:
            raise FeatureSnapshotError(
                f"{name}.{part} is not reproducible from {source['dataset']}@{source['snapshot'][:12]}"
            )
    return dict(meta)


class _PinnedRepo:
    """Minimal repository view that resolves one dataset to a fixed snapshot id."""

    def __init__(self, repo: Repository, dataset: str, snapshot_id: str) -> None:
        self._repo, self._dataset, self._snapshot = repo, dataset, snapshot_id

    def snapshot(self, name: str, rev: str = "HEAD") -> Snapshot:
        if name != self._dataset:
            raise FeatureSnapshotError(f"{name!r} is not the recorded source {self._dataset!r}")
        return self._repo.get_snapshot_by_id(self._snapshot)

    def read_snapshot(self, snapshot_id: str) -> Records:
        return self._repo.read_snapshot(snapshot_id)


__all__ = [
    "FeatureSet",
    "FeatureSnapshot",
    "Split",
    "dataset_name",
    "freeze",
    "hash_split",
    "load",
    "meta_name",
    "range_split",
    "verify",
]
