"""Reading tabular files into records (JSON, JSON Lines and CSV).

CSV carries no types, so when a :class:`~datakern.contracts.schema.Schema` is
given each cell is coerced to the declared type. Cells that cannot be coerced
are kept as strings, so validation reports them as ``type_mismatch`` instead
of hiding the problem.
"""

from __future__ import annotations

import csv
import datetime as _dt
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from datakern._canonical import denormalize
from datakern._tabular import Records, to_records
from datakern.contracts.schema import Schema
from datakern.contracts.types import DataType

_TRUE = {"true", "t", "1", "yes", "y"}
_FALSE = {"false", "f", "0", "no", "n"}


def _coerce(dtype: DataType, raw: str) -> Any:
    if raw == "":
        return None
    try:
        if dtype.is_integer:
            return int(raw)
        if dtype.is_float:
            return float(raw)
        if dtype is DataType.BOOL:
            lowered = raw.strip().lower()
            if lowered in _TRUE:
                return True
            if lowered in _FALSE:
                return False
            return raw
        if dtype is DataType.DECIMAL:
            return Decimal(raw)
        if dtype is DataType.DATE:
            return _dt.date.fromisoformat(raw)
        if dtype is DataType.TIMESTAMP:
            return _dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dtype is DataType.JSON:
            return json.loads(raw)
    except (ValueError, InvalidOperation):
        return raw
    return raw


def read_table(path: str | Path, schema: Schema | None = None) -> Records:
    """Read ``.json``, ``.jsonl``/``.ndjson`` or ``.csv`` into records."""
    file = Path(path)
    suffix = file.suffix.lower()
    if suffix in (".jsonl", ".ndjson"):
        with file.open(encoding="utf-8") as fh:
            return [denormalize(json.loads(line)) for line in fh if line.strip()]
    if suffix == ".json":
        return to_records(denormalize(json.loads(file.read_text(encoding="utf-8"))))
    if suffix == ".csv":
        types = {f.name: f.type for f in schema.fields} if schema is not None else {}
        with file.open(encoding="utf-8", newline="") as fh:
            rows: Records = []
            for row in csv.DictReader(fh):
                rows.append(
                    {k: (_coerce(types[k], v) if k in types else v) for k, v in row.items() if k is not None}
                )
            return rows
    raise ValueError(f"unsupported file type {file.suffix!r}: use .json, .jsonl, .ndjson or .csv")
