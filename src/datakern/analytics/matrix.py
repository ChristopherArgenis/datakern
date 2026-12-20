"""A small dense numeric matrix: the bridge from tables to linear algebra.

Pure Python so the core keeps zero heavy dependencies; :meth:`Matrix.to_numpy`
hands the data to NumPy when it is installed.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal
from typing import Any

from datakern.core.exceptions import ExpressionError


class Matrix:
    """Row-major ``n x m`` matrix of floats with optional column names."""

    __slots__ = ("columns", "rows")

    def __init__(self, rows: Sequence[Sequence[float]], columns: Sequence[str] | None = None) -> None:
        data = [[float(v) for v in row] for row in rows]
        width = len(data[0]) if data else (len(columns) if columns is not None else 0)
        if any(len(row) != width for row in data):
            raise ExpressionError("all matrix rows must have the same length")
        if columns is not None and len(columns) != width:
            raise ExpressionError(f"{len(columns)} column names for {width} columns")
        self.rows: list[list[float]] = data
        self.columns: list[str] = list(columns) if columns is not None else [f"c{i}" for i in range(width)]

    @classmethod
    def from_records(
        cls, records: Iterable[Mapping[str, Any]], columns: Sequence[str], *, nulls: str | float = "error"
    ) -> Matrix:
        if nulls not in ("error", "drop") and not isinstance(nulls, (int, float)):
            raise ExpressionError("nulls must be 'error', 'drop' or a number")
        rows: list[list[float]] = []
        for index, record in enumerate(records):
            values = [record.get(c) for c in columns]
            if any(v is None for v in values):
                if nulls == "drop":
                    continue
                if nulls == "error":
                    missing = [c for c, v in zip(columns, values, strict=True) if v is None]
                    raise ExpressionError(
                        f"row {index} has nulls in {missing}; pass nulls='drop' or a fill value"
                    )
                values = [float(nulls) if v is None else v for v in values]
            row = []
            for c, v in zip(columns, values, strict=True):
                if isinstance(v, bool):
                    row.append(1.0 if v else 0.0)
                elif isinstance(v, (int, float, Decimal)):
                    row.append(float(v))
                else:
                    raise ExpressionError(f"row {index}, column {c!r}: {v!r} is not numeric")
            rows.append(row)
        return cls(rows, columns)

    # -- shape ----------------------------------------------------------------
    @property
    def shape(self) -> tuple[int, int]:
        return (len(self.rows), len(self.columns))

    def __len__(self) -> int:
        return len(self.rows)

    def __repr__(self) -> str:
        return f"Matrix(shape={self.shape}, columns={self.columns})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Matrix) and self.rows == other.rows and self.columns == other.columns

    __hash__ = None  # type: ignore[assignment]

    def column(self, name: str) -> list[float]:
        j = self.columns.index(name)
        return [row[j] for row in self.rows]

    # -- algebra --------------------------------------------------------------
    @property
    def T(self) -> Matrix:
        n, m = self.shape
        return Matrix([[self.rows[i][j] for i in range(n)] for j in range(m)])

    def __matmul__(self, other: Matrix) -> Matrix:
        _, k = self.shape
        k2, m = other.shape
        if k != k2:
            raise ExpressionError(f"cannot multiply {self.shape} by {other.shape}")
        cols = list(zip(*other.rows, strict=True)) if other.rows else [()] * m
        return Matrix(
            [[math.fsum(a * b for a, b in zip(row, col, strict=True)) for col in cols] for row in self.rows],
            other.columns if other.columns else None,
        )

    def column_means(self) -> list[float]:
        n = len(self.rows)
        if n == 0:
            raise ExpressionError("mean of an empty matrix")
        return [math.fsum(col) / n for col in zip(*self.rows, strict=True)]

    def column_stds(self) -> list[float]:
        """Sample standard deviation per column (ddof=1)."""
        n = len(self.rows)
        if n < 2:
            raise ExpressionError("standard deviation needs at least two rows")
        means = self.column_means()
        return [
            math.sqrt(math.fsum((v - mu) ** 2 for v in col) / (n - 1))
            for col, mu in zip(zip(*self.rows, strict=True), means, strict=True)
        ]

    def standardize(self) -> tuple[Matrix, list[float], list[float]]:
        """``(z-scores, means, stds)``; constant columns are centred but not scaled."""
        means, stds = self.column_means(), self.column_stds()
        scale = [s if s > 0 else 1.0 for s in stds]
        rows = [[(v - mu) / s for v, mu, s in zip(row, means, scale, strict=True)] for row in self.rows]
        return Matrix(rows, self.columns), means, stds

    def to_records(self) -> list[dict[str, float]]:
        return [dict(zip(self.columns, row, strict=True)) for row in self.rows]

    def to_numpy(self) -> Any:
        import importlib

        try:
            np = importlib.import_module("numpy")
        except ImportError as exc:  # pragma: no cover - depends on the environment
            raise ImportError("Matrix.to_numpy needs numpy: pip install numpy") from exc
        return np.asarray(self.rows, dtype=float).reshape(self.shape)


__all__ = ["Matrix"]
