"""Canonical, deterministic serialization used for every hash in datakern.

Two values that are equal produce byte-identical output on every platform and
Python version, so SHA-256 digests are stable and reproducible.

Encoding rules
--------------
* JSON with sorted keys, no insignificant whitespace, UTF-8, ``allow_nan=False``.
* ``bool``/``int``/``str``/``None`` map to their JSON counterparts; ``float``
  uses Python's shortest round-trip ``repr`` (as ``json`` does).
* Values JSON cannot express are tagged as single-key objects whose key starts
  with ``$``: ``{"$float": "nan"}``, ``{"$datetime": "..."}``, ``{"$date": ...}``,
  ``{"$time": ...}``, ``{"$decimal": "..."}``, ``{"$bytes": "<base64>"}``.
* User mapping keys that start with ``$`` are escaped with an extra ``$`` so a
  user value can never collide with a tag (the encoding is injective).
* NumPy-style scalars (anything exposing ``.item()``) are unwrapped first.
"""

from __future__ import annotations

import base64
import datetime as _dt
import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any
from uuid import UUID

from datakern.core.exceptions import SerializationError

_TAGS = ("$float", "$datetime", "$date", "$time", "$decimal", "$bytes")


def normalize(value: Any) -> Any:
    """Convert ``value`` into a JSON-compatible tree following the rules above."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        if math.isnan(value):
            return {"$float": "nan"}
        if math.isinf(value):
            return {"$float": "inf" if value > 0 else "-inf"}
        return float(value)
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise SerializationError(f"mapping keys must be str, got {type(key).__name__}")
            out["$" + key if key.startswith("$") else key] = normalize(item)
        return out
    if isinstance(value, (list, tuple)):
        return [normalize(v) for v in value]
    # datetime must be checked before date (datetime is a subclass of date).
    if isinstance(value, _dt.datetime):
        return {"$datetime": value.isoformat()}
    if isinstance(value, _dt.date):
        return {"$date": value.isoformat()}
    if isinstance(value, _dt.time):
        return {"$time": value.isoformat()}
    if isinstance(value, Decimal):
        return {"$decimal": str(value)}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$bytes": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, UUID):
        return str(value)
    item = getattr(value, "item", None)
    if callable(item):  # numpy / pandas scalar
        try:
            unwrapped = item()
        except Exception as exc:  # pragma: no cover - defensive
            raise SerializationError(f"cannot unwrap scalar {value!r}") from exc
        if unwrapped is not value:
            return normalize(unwrapped)
    raise SerializationError(f"value of type {type(value).__name__} is not canonically serializable")


def denormalize(value: Any) -> Any:
    """Inverse of :func:`normalize` (tuples come back as lists)."""
    if isinstance(value, list):
        return [denormalize(v) for v in value]
    if isinstance(value, dict):
        if len(value) == 1:
            ((key, raw),) = value.items()
            if key in _TAGS:
                return _decode_tag(key, raw)
        return {(k[1:] if k.startswith("$$") else k): denormalize(v) for k, v in value.items()}
    return value


def _decode_tag(tag: str, raw: str) -> Any:
    if tag == "$float":
        return float(raw)
    if tag == "$datetime":
        return _dt.datetime.fromisoformat(raw)
    if tag == "$date":
        return _dt.date.fromisoformat(raw)
    if tag == "$time":
        return _dt.time.fromisoformat(raw)
    if tag == "$decimal":
        return Decimal(raw)
    return base64.b64decode(raw.encode("ascii"))


def canonical_json(value: Any) -> str:
    """Return the canonical JSON text for ``value``."""
    return json.dumps(
        normalize(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def canonical_bytes(value: Any) -> bytes:
    """Return the canonical UTF-8 bytes for ``value``."""
    try:
        return canonical_json(value).encode("utf-8")
    except UnicodeEncodeError as exc:  # lone surrogates and similar
        raise SerializationError(f"value contains text that is not valid UTF-8: {exc}") from exc


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fingerprint(value: Any) -> str:
    """SHA-256 of the canonical encoding of ``value``."""
    return sha256_hex(canonical_bytes(value))


def encode_records(records: Iterable[Mapping[str, Any]]) -> bytes:
    """Encode records as canonical JSON Lines (one row per line, ``\\n`` terminated)."""
    return b"".join(canonical_bytes(row) + b"\n" for row in records)


def decode_records(payload: bytes) -> list[dict[str, Any]]:
    """Inverse of :func:`encode_records`."""
    return [denormalize(json.loads(line)) for line in payload.decode("utf-8").splitlines() if line]


def dataset_digest(records: Iterable[Mapping[str, Any]]) -> tuple[str, int]:
    """Return ``(sha256_hex, byte_size)`` of the canonical JSON Lines encoding.

    This digest is the dataset identity used by manifests *and* by the state
    store, so a manifest hash can be looked up directly as a data object id.
    """
    digest = hashlib.sha256()
    size = 0
    for row in records:
        line = canonical_bytes(row) + b"\n"
        digest.update(line)
        size += len(line)
    return digest.hexdigest(), size
