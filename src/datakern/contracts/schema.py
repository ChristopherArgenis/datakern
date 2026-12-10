"""Declarative schemas and versioned data contracts."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from datakern._canonical import fingerprint
from datakern.contracts.types import DataType
from datakern.core.exceptions import ContractDefinitionError

CONTRACT_SCHEMA_URI = "https://specs.datakern.org/v1/contract.json"

_FIELD_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CONTRACT_ID_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]{0,127}$")
_SEMVER_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z\-]+(?:\.[0-9A-Za-z\-]+)*)?"
    r"(?:\+[0-9A-Za-z\-]+(?:\.[0-9A-Za-z\-]+)*)?$"
)

_FIELD_KEYS = {
    "name",
    "type",
    "nullable",
    "unique",
    "min",
    "max",
    "allowed_values",
    "pattern",
    "allow_nan",
    "description",
}


def _coerce_type(value: Any) -> DataType:
    if isinstance(value, DataType):
        return value
    try:
        return DataType(value)
    except ValueError:
        valid = ", ".join(t.value for t in DataType)
        raise ContractDefinitionError(f"unknown data type {value!r}; valid types: {valid}") from None


@dataclass(frozen=True)
class Field:
    """A column of a schema.

    ``nullable`` defaults to ``False``: datakern is strict unless told otherwise.
    ``min``/``max`` apply to numeric, date and timestamp columns. ``allow_nan``
    controls whether float columns accept NaN (rejected by default, because NaN
    silently passes every range comparison).
    """

    name: str
    type: DataType
    nullable: bool = False
    unique: bool = False
    min: Any = None
    max: Any = None
    allowed_values: tuple[Any, ...] | None = None
    pattern: str | None = None
    allow_nan: bool = False
    description: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _FIELD_NAME_RE.match(self.name):
            raise ContractDefinitionError(
                f"invalid field name {self.name!r}: use letters, digits and underscores"
            )
        object.__setattr__(self, "type", _coerce_type(self.type))
        for flag in ("nullable", "unique", "allow_nan"):
            if not isinstance(getattr(self, flag), bool):
                raise ContractDefinitionError(f"field {self.name!r}: {flag} must be a bool")
        if (self.min is not None or self.max is not None) and not self.type.is_orderable:
            raise ContractDefinitionError(
                f"field {self.name!r}: min/max are not supported for type {self.type.value}"
            )
        if self.min is not None and self.max is not None:
            try:
                if self.min > self.max:
                    raise ContractDefinitionError(
                        f"field {self.name!r}: min ({self.min}) is greater than max ({self.max})"
                    )
            except TypeError:
                raise ContractDefinitionError(
                    f"field {self.name!r}: min and max are not comparable"
                ) from None
        if self.allowed_values is not None:
            raw: object = self.allowed_values  # may be any user-supplied value at runtime
            if isinstance(raw, (str, bytes)) or not isinstance(raw, Iterable):
                raise ContractDefinitionError(f"field {self.name!r}: allowed_values must be a list")
            object.__setattr__(self, "allowed_values", tuple(self.allowed_values))
        if self.pattern is not None:
            if self.type is not DataType.STRING:
                raise ContractDefinitionError(f"field {self.name!r}: pattern is only valid for string fields")
            try:
                re.compile(self.pattern)
            except re.error as exc:
                raise ContractDefinitionError(f"field {self.name!r}: invalid pattern: {exc}") from None
        if self.allow_nan and not self.type.is_float:
            raise ContractDefinitionError(f"field {self.name!r}: allow_nan requires a float type")

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"name": self.name, "type": self.type.value, "nullable": self.nullable}
        if self.unique:
            out["unique"] = True
        if self.min is not None:
            out["min"] = self.min
        if self.max is not None:
            out["max"] = self.max
        if self.allowed_values is not None:
            out["allowed_values"] = list(self.allowed_values)
        if self.pattern is not None:
            out["pattern"] = self.pattern
        if self.allow_nan:
            out["allow_nan"] = True
        if self.description is not None:
            out["description"] = self.description
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Field:
        if not isinstance(data, Mapping):
            raise ContractDefinitionError(f"field definition must be an object, got {data!r}")
        unknown = set(data) - _FIELD_KEYS
        if unknown:
            raise ContractDefinitionError(f"unknown field attributes: {sorted(unknown)}")
        if "name" not in data or "type" not in data:
            raise ContractDefinitionError("field definition requires 'name' and 'type'")
        return cls(**dict(data))


@dataclass(frozen=True)
class Schema:
    """An ordered set of fields.

    In ``strict_mode`` (default) rows must carry exactly the declared columns:
    unexpected and missing columns are violations.
    """

    fields: tuple[Field, ...]
    strict_mode: bool = True

    def __post_init__(self) -> None:
        fields = tuple(self.fields)
        for f in fields:
            if not isinstance(f, Field):
                raise ContractDefinitionError(f"schema fields must be Field instances, got {f!r}")
        names = [f.name for f in fields]
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ContractDefinitionError(f"duplicate field names: {duplicates}")
        if not isinstance(self.strict_mode, bool):
            raise ContractDefinitionError("strict_mode must be a bool")
        object.__setattr__(self, "fields", fields)

    @property
    def names(self) -> list[str]:
        return [f.name for f in self.fields]

    def field(self, name: str) -> Field:
        for f in self.fields:
            if f.name == name:
                return f
        raise KeyError(name)

    def __contains__(self, name: object) -> bool:
        return any(f.name == name for f in self.fields)

    def __len__(self) -> int:
        return len(self.fields)

    def to_dict(self) -> dict[str, Any]:
        return {"strict_mode": self.strict_mode, "fields": [f.to_dict() for f in self.fields]}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Schema:
        if not isinstance(data, Mapping):
            raise ContractDefinitionError("schema must be an object")
        unknown = set(data) - {"strict_mode", "fields"}
        if unknown:
            raise ContractDefinitionError(f"unknown schema attributes: {sorted(unknown)}")
        raw_fields = data.get("fields")
        if not isinstance(raw_fields, list):
            raise ContractDefinitionError("schema.fields must be a list")
        return cls(
            fields=tuple(Field.from_dict(f) for f in raw_fields),
            strict_mode=data.get("strict_mode", True),
        )


_CONTRACT_KEYS = {
    "$schema",
    "contract_id",
    "version",
    "description",
    "dataset",
    "schema",
    # Present in manifests; accepted so a manifest can be read back as a contract.
    "lineage",
    "environment",
    "manifest_sha256",
}


@dataclass(frozen=True)
class Contract:
    """A versioned, immutable data contract.

    The JSON form mirrors section 4 of the specification::

        {"$schema": "...", "contract_id": "...", "version": "1.2.0",
         "dataset": {"name": "..."}, "schema": {"strict_mode": true, "fields": [...]}}
    """

    contract_id: str
    version: str
    schema: Schema
    dataset_name: str | None = None
    description: str | None = None
    _fingerprint: str = field(default="", init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not isinstance(self.contract_id, str) or not _CONTRACT_ID_RE.match(self.contract_id):
            raise ContractDefinitionError(f"invalid contract_id {self.contract_id!r}")
        if not isinstance(self.version, str) or not _SEMVER_RE.match(self.version):
            raise ContractDefinitionError(
                f"invalid version {self.version!r}: use semantic versioning (MAJOR.MINOR.PATCH)"
            )
        if not isinstance(self.schema, Schema):
            raise ContractDefinitionError("schema must be a Schema instance")
        object.__setattr__(self, "_fingerprint", fingerprint(self.to_dict()))

    # ------------------------------------------------------------------ #
    @classmethod
    def define(
        cls,
        contract_id: str,
        version: str,
        fields: Iterable[Field | Mapping[str, Any]],
        *,
        strict: bool = True,
        dataset_name: str | None = None,
        description: str | None = None,
    ) -> Contract:
        """Convenience constructor accepting ``Field`` objects or plain dicts."""
        built = tuple(f if isinstance(f, Field) else Field.from_dict(f) for f in fields)
        return cls(
            contract_id=contract_id,
            version=version,
            schema=Schema(built, strict_mode=strict),
            dataset_name=dataset_name,
            description=description,
        )

    @property
    def fingerprint(self) -> str:
        """SHA-256 of the canonical contract definition."""
        return self._fingerprint

    @property
    def ref(self) -> dict[str, str]:
        """Compact reference stored alongside snapshots."""
        return {
            "contract_id": self.contract_id,
            "version": self.version,
            "fingerprint": self.fingerprint,
        }

    def evolve(self, version: str, **changes: Any) -> Contract:
        """Return a new contract version with ``changes`` applied."""
        if version == self.version:
            raise ContractDefinitionError("an evolved contract needs a new version")
        return replace(self, version=version, **changes)

    def validate(self, data: Any, **kwargs: Any) -> Any:
        """Shortcut for :func:`datakern.contracts.validator.validate`."""
        from datakern.contracts.validator import validate

        return validate(data, self, **kwargs)

    # ------------------------------------------------------------------ #
    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "$schema": CONTRACT_SCHEMA_URI,
            "contract_id": self.contract_id,
            "version": self.version,
        }
        if self.description is not None:
            out["description"] = self.description
        if self.dataset_name is not None:
            out["dataset"] = {"name": self.dataset_name}
        out["schema"] = self.schema.to_dict()
        return out

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Contract:
        if not isinstance(data, Mapping):
            raise ContractDefinitionError("contract must be a JSON object")
        unknown = set(data) - _CONTRACT_KEYS
        if unknown:
            raise ContractDefinitionError(f"unknown contract attributes: {sorted(unknown)}")
        for key in ("contract_id", "version", "schema"):
            if key not in data:
                raise ContractDefinitionError(f"contract is missing {key!r}")
        dataset = data.get("dataset") or {}
        if not isinstance(dataset, Mapping):
            raise ContractDefinitionError("contract.dataset must be an object")
        return cls(
            contract_id=data["contract_id"],
            version=data["version"],
            schema=Schema.from_dict(data["schema"]),
            dataset_name=dataset.get("name"),
            description=data.get("description"),
        )

    @classmethod
    def from_json(cls, text: str) -> Contract:
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ContractDefinitionError(f"contract is not valid JSON: {exc}") from None
        return cls.from_dict(data)

    @classmethod
    def load(cls, path: str | Path) -> Contract:
        return cls.from_json(Path(path).read_text(encoding="utf-8"))

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.write_text(self.to_json() + "\n", encoding="utf-8")
        return target
