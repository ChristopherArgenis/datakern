"""Logical data types understood by datakern contracts."""

from __future__ import annotations

import datetime as _dt
import math
from decimal import Decimal
from enum import Enum
from typing import Any

from datakern._canonical import canonical_bytes
from datakern.core.exceptions import SerializationError


class DataType(str, Enum):
    """Logical column types. Values are the strings used in contract JSON."""

    STRING = "string"
    BOOL = "bool"
    INT8 = "int8"
    INT16 = "int16"
    INT32 = "int32"
    INT64 = "int64"
    UINT8 = "uint8"
    UINT16 = "uint16"
    UINT32 = "uint32"
    UINT64 = "uint64"
    FLOAT32 = "float32"
    FLOAT64 = "float64"
    DECIMAL = "decimal"
    DATE = "date"
    TIMESTAMP = "timestamp"
    BYTES = "bytes"
    JSON = "json"

    def __str__(self) -> str:  # pragma: no cover - cosmetic
        return self.value

    @property
    def is_integer(self) -> bool:
        return self in INTEGER_BOUNDS

    @property
    def is_float(self) -> bool:
        return self in (DataType.FLOAT32, DataType.FLOAT64)

    @property
    def is_numeric(self) -> bool:
        return self.is_integer or self.is_float or self is DataType.DECIMAL

    @property
    def is_orderable(self) -> bool:
        """Types for which ``min``/``max`` bounds are meaningful."""
        return self.is_numeric or self in (DataType.DATE, DataType.TIMESTAMP)


INTEGER_BOUNDS: dict[DataType, tuple[int, int]] = {
    DataType.INT8: (-(2**7), 2**7 - 1),
    DataType.INT16: (-(2**15), 2**15 - 1),
    DataType.INT32: (-(2**31), 2**31 - 1),
    DataType.INT64: (-(2**63), 2**63 - 1),
    DataType.UINT8: (0, 2**8 - 1),
    DataType.UINT16: (0, 2**16 - 1),
    DataType.UINT32: (0, 2**32 - 1),
    DataType.UINT64: (0, 2**64 - 1),
}

FLOAT32_MAX = 3.4028234663852886e38

# Violation codes returned by :func:`check_value`.
TYPE_MISMATCH = "type_mismatch"
OUT_OF_TYPE_RANGE = "out_of_type_range"
INVALID_UTF8 = "invalid_utf8"


def unwrap_scalar(value: Any) -> Any:
    """Unwrap NumPy/pandas scalars into plain Python values."""
    if isinstance(value, (bool, int, float, str, bytes, Decimal, _dt.date)):
        return value
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return item()
        except Exception:  # pragma: no cover - defensive
            return value
    return value


def check_value(dtype: DataType, value: Any) -> tuple[str, str] | None:
    """Check a non-null ``value`` against ``dtype``.

    Returns ``None`` when the value conforms, otherwise ``(code, message)``.
    """
    value = unwrap_scalar(value)

    if dtype is DataType.STRING:
        if not isinstance(value, str):
            return TYPE_MISMATCH, f"expected string, got {type(value).__name__}"
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            return INVALID_UTF8, "string is not valid UTF-8 (lone surrogate)"
        return None

    if dtype is DataType.BOOL:
        if not isinstance(value, bool):
            return TYPE_MISMATCH, f"expected bool, got {type(value).__name__}"
        return None

    if dtype.is_integer:
        if isinstance(value, bool) or not isinstance(value, int):
            return TYPE_MISMATCH, f"expected {dtype.value}, got {type(value).__name__}"
        low, high = INTEGER_BOUNDS[dtype]
        if not low <= value <= high:
            return OUT_OF_TYPE_RANGE, f"{value} does not fit in {dtype.value} [{low}, {high}]"
        return None

    if dtype.is_float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return TYPE_MISMATCH, f"expected {dtype.value}, got {type(value).__name__}"
        if (
            dtype is DataType.FLOAT32
            and isinstance(value, float)
            and math.isfinite(value)
            and abs(value) > FLOAT32_MAX
        ):
            return OUT_OF_TYPE_RANGE, f"{value} overflows float32"
        if dtype is DataType.FLOAT32 and isinstance(value, int) and abs(value) > FLOAT32_MAX:
            return OUT_OF_TYPE_RANGE, f"{value} overflows float32"
        return None

    if dtype is DataType.DECIMAL:
        if isinstance(value, bool) or not isinstance(value, (Decimal, int)):
            return TYPE_MISMATCH, f"expected decimal, got {type(value).__name__}"
        return None

    if dtype is DataType.TIMESTAMP:
        if not isinstance(value, _dt.datetime):
            return TYPE_MISMATCH, f"expected timestamp, got {type(value).__name__}"
        return None

    if dtype is DataType.DATE:
        if not isinstance(value, _dt.date) or isinstance(value, _dt.datetime):
            return TYPE_MISMATCH, f"expected date, got {type(value).__name__}"
        return None

    if dtype is DataType.BYTES:
        if not isinstance(value, (bytes, bytearray)):
            return TYPE_MISMATCH, f"expected bytes, got {type(value).__name__}"
        return None

    # DataType.JSON: anything that can be canonically serialized.
    try:
        canonical_bytes(value)
    except SerializationError as exc:
        return TYPE_MISMATCH, f"expected JSON-serializable value: {exc}"
    return None


def infer_type(value: Any) -> DataType:
    """Best-effort logical type of a single non-null Python value."""
    value = unwrap_scalar(value)
    if isinstance(value, bool):
        return DataType.BOOL
    if isinstance(value, int):
        return DataType.INT64
    if isinstance(value, float):
        return DataType.FLOAT64
    if isinstance(value, str):
        return DataType.STRING
    if isinstance(value, Decimal):
        return DataType.DECIMAL
    if isinstance(value, _dt.datetime):
        return DataType.TIMESTAMP
    if isinstance(value, _dt.date):
        return DataType.DATE
    if isinstance(value, (bytes, bytearray)):
        return DataType.BYTES
    return DataType.JSON


def unify_types(a: DataType, b: DataType) -> DataType:
    """Smallest common type of two inferred types."""
    if a is b:
        return a
    if {a, b} <= {DataType.INT64, DataType.FLOAT64}:
        return DataType.FLOAT64
    return DataType.JSON
