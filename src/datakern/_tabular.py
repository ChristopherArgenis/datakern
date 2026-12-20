"""Conversion of tabular inputs into the internal record representation.

datakern's core is dependency-free: tabular data travels as a list of
``dict`` rows. Accepted inputs:

* a sequence of mappings (row-oriented),
* a mapping of equal-length sequences (column-oriented),
* any DataFrame-like object exposing ``to_dict(orient="records")`` (pandas)
  or ``to_dicts()`` (polars).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

Record = dict[str, Any]
Records = list[Record]


def to_records(data: Any) -> Records:
    """Return a fresh list of fresh ``dict`` rows built from ``data``.

    Raises :class:`TypeError` if ``data`` is not a supported tabular container.
    """
    if isinstance(data, (str, bytes, bytearray)):
        raise TypeError("tabular data cannot be a string or bytes")

    to_dicts = getattr(data, "to_dicts", None)  # polars
    if callable(to_dicts) and hasattr(data, "columns"):
        return [dict(row) for row in to_dicts()]
    to_dict = getattr(data, "to_dict", None)  # pandas
    if callable(to_dict) and hasattr(data, "columns"):
        return [dict(row) for row in to_dict(orient="records")]

    if isinstance(data, Mapping):
        return _from_columns(data)

    if isinstance(data, Sequence):
        rows: Records = []
        for index, row in enumerate(data):
            if not isinstance(row, Mapping):
                raise TypeError(f"row {index} is a {type(row).__name__}, expected a mapping")
            rows.append(dict(row))
        return rows

    raise TypeError(f"unsupported tabular container: {type(data).__name__}")


def _from_columns(columns: Mapping[Any, Any]) -> Records:
    if not columns:
        return []
    lengths = set()
    for name, values in columns.items():
        if not isinstance(name, str):
            raise TypeError(f"column names must be str, got {type(name).__name__}")
        if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Sequence):
            raise TypeError(
                f"column {name!r} is not a sequence; a single mapping is read as columns, "
                "wrap a single row in a list"
            )
        lengths.add(len(values))
    if len(lengths) != 1:
        raise TypeError(f"columns have different lengths: {sorted(lengths)}")
    names = list(columns)
    return [
        dict(zip(names, values, strict=True)) for values in zip(*(columns[n] for n in names), strict=True)
    ]


def column_names(records: Records) -> list[str]:
    """Union of keys in order of first appearance."""
    seen: dict[str, None] = {}
    for row in records:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)
