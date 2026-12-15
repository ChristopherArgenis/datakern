"""Cryptographic manifests: tamper-evident certificates for datasets.

A manifest binds a dataset's SHA-256 digest to the contract it satisfies, its
upstream lineage and the execution environment. The manifest itself carries a
``manifest_sha256`` computed over its canonical form, so any edit to the file
is detected on load.
"""

from __future__ import annotations

import datetime as _dt
import json
import platform
import secrets
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from datakern._canonical import dataset_digest, fingerprint
from datakern._tabular import to_records
from datakern.contracts.schema import CONTRACT_SCHEMA_URI, Contract, Schema
from datakern.contracts.validator import enforce, validate
from datakern.core.exceptions import ManifestIntegrityError


def new_execution_id() -> str:
    """Random execution id shaped like ``run_94a20b7a_81e3``."""
    token = secrets.token_hex(6)
    return f"run_{token[:8]}_{token[8:]}"


def utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def environment_spec() -> dict[str, str]:
    """Description of the runtime that produced a manifest."""
    from datakern.__version__ import __version__

    return {
        "datakern": __version__,
        "python": platform.python_version(),
        "implementation": sys.implementation.name,
        "platform": platform.platform(),
    }


@dataclass(frozen=True)
class DatasetInfo:
    name: str
    hash_sha256: str
    row_count: int
    byte_size: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "hash_sha256": self.hash_sha256,
            "row_count": self.row_count,
            "byte_size": self.byte_size,
        }


@dataclass(frozen=True)
class Lineage:
    upstream_sources: tuple[str, ...]
    execution_id: str
    timestamp_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "upstream_sources": list(self.upstream_sources),
            "execution_id": self.execution_id,
            "timestamp_utc": self.timestamp_utc,
        }


_MANIFEST_KEYS = frozenset(
    {"$schema", "contract_id", "version", "dataset", "schema", "lineage", "environment", "manifest_sha256"}
)
_DATASET_KEYS = frozenset({"name", "hash_sha256", "row_count", "byte_size"})
_LINEAGE_KEYS = frozenset({"upstream_sources", "execution_id", "timestamp_utc"})


def _reject_unknown(data: Any, allowed: frozenset[str], where: str) -> None:
    if not isinstance(data, Mapping):
        raise ManifestIntegrityError(f"{where} must be an object")
    unknown = set(data) - allowed
    if unknown:
        raise ManifestIntegrityError(f"{where} has unknown keys: {sorted(map(str, unknown))}")


@dataclass(frozen=True)
class Manifest:
    contract_id: str
    version: str
    dataset: DatasetInfo
    schema: Schema
    lineage: Lineage
    environment: Mapping[str, str] | None = field(default=None)

    # ------------------------------------------------------------------ #
    def _body(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "$schema": CONTRACT_SCHEMA_URI,
            "contract_id": self.contract_id,
            "version": self.version,
            "dataset": self.dataset.to_dict(),
            "schema": self.schema.to_dict(),
            "lineage": self.lineage.to_dict(),
        }
        if self.environment is not None:
            body["environment"] = dict(self.environment)
        return body

    @property
    def digest(self) -> str:
        """SHA-256 over the canonical manifest body (without the digest itself)."""
        return fingerprint(self._body())

    def to_dict(self) -> dict[str, Any]:
        body = self._body()
        body["manifest_sha256"] = self.digest
        return body

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)

    def contract(self) -> Contract:
        """The contract this manifest certifies."""
        return Contract(
            contract_id=self.contract_id,
            version=self.version,
            schema=self.schema,
            dataset_name=self.dataset.name,
        )

    # ------------------------------------------------------------------ #
    @classmethod
    def from_dict(cls, data: Mapping[str, Any], *, verify_digest: bool = True) -> Manifest:
        # Strict: anything the digest does not cover is refused, so a manifest
        # file cannot smuggle unsigned fields to downstream consumers.
        _reject_unknown(data, _MANIFEST_KEYS, "manifest")
        try:
            ds = data["dataset"]
            lin = data["lineage"]
            _reject_unknown(ds, _DATASET_KEYS, "manifest.dataset")
            _reject_unknown(lin, _LINEAGE_KEYS, "manifest.lineage")
            if data.get("$schema", CONTRACT_SCHEMA_URI) != CONTRACT_SCHEMA_URI:
                raise ValueError(f"unsupported $schema {data.get('$schema')!r}")
            manifest = cls(
                contract_id=data["contract_id"],
                version=data["version"],
                dataset=DatasetInfo(
                    name=ds["name"],
                    hash_sha256=ds["hash_sha256"],
                    row_count=int(ds["row_count"]),
                    byte_size=int(ds["byte_size"]),
                ),
                schema=Schema.from_dict(data["schema"]),
                lineage=Lineage(
                    upstream_sources=tuple(lin.get("upstream_sources", ())),
                    execution_id=lin["execution_id"],
                    timestamp_utc=lin["timestamp_utc"],
                ),
                environment=data.get("environment"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestIntegrityError(f"malformed manifest: {exc!r}") from None
        expected = data.get("manifest_sha256")
        if verify_digest:
            if expected is None:
                raise ManifestIntegrityError("manifest has no manifest_sha256")
            if expected != manifest.digest:
                raise ManifestIntegrityError(
                    "manifest_sha256 does not match the manifest body (tampered or corrupted)"
                )
        return manifest

    @classmethod
    def from_json(cls, text: str, *, verify_digest: bool = True) -> Manifest:
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ManifestIntegrityError(f"manifest is not valid JSON: {exc}") from None
        if not isinstance(data, Mapping):
            raise ManifestIntegrityError("manifest must be a JSON object")
        return cls.from_dict(data, verify_digest=verify_digest)

    @classmethod
    def load(cls, path: str | Path, *, verify_digest: bool = True) -> Manifest:
        return cls.from_json(Path(path).read_text(encoding="utf-8"), verify_digest=verify_digest)

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.write_text(self.to_json() + "\n", encoding="utf-8")
        return target

    # ------------------------------------------------------------------ #
    def verify(self, data: Any, *, check_contract: bool = True) -> None:
        """Raise :class:`ManifestIntegrityError` unless ``data`` matches this manifest."""
        records = to_records(data)
        digest, size = dataset_digest(records)
        if digest != self.dataset.hash_sha256:
            raise ManifestIntegrityError(
                f"dataset hash mismatch: manifest {self.dataset.hash_sha256[:12]}…, data {digest[:12]}…"
            )
        if len(records) != self.dataset.row_count or size != self.dataset.byte_size:
            raise ManifestIntegrityError("dataset row_count/byte_size mismatch")
        if check_contract:
            report = validate(records, self.schema)
            if not report.ok:
                raise ManifestIntegrityError(
                    "data no longer satisfies the manifest schema:\n" + report.summary()
                )


def build_manifest(
    data: Any,
    contract: Contract,
    *,
    dataset_name: str | None = None,
    upstream_sources: Iterable[str] = (),
    execution_id: str | None = None,
    timestamp_utc: str | None = None,
    validate_data: bool = True,
    include_environment: bool = True,
) -> Manifest:
    """Validate ``data`` against ``contract`` and certify it with a manifest.

    Raises :class:`~datakern.core.exceptions.ContractViolationError` when the
    data violates the contract (unless ``validate_data=False``).
    """
    records = enforce(data, contract) if validate_data else to_records(data)
    digest, size = dataset_digest(records)
    name = dataset_name or contract.dataset_name or contract.contract_id
    sources = upstream_sources if not isinstance(upstream_sources, str) else (upstream_sources,)
    return Manifest(
        contract_id=contract.contract_id,
        version=contract.version,
        dataset=DatasetInfo(name=name, hash_sha256=digest, row_count=len(records), byte_size=size),
        schema=contract.schema,
        lineage=Lineage(
            upstream_sources=tuple(sources),
            execution_id=execution_id or new_execution_id(),
            timestamp_utc=timestamp_utc or utc_now(),
        ),
        environment=environment_spec() if include_environment else None,
    )
