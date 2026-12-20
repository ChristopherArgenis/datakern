"""Layer 2 — analytics and exploration.

* :mod:`~datakern.analytics.lazy`: lazy, optimizable tabular transformations
  (:class:`LazyFrame`) and :class:`Matrix` for numeric work.
* :mod:`~datakern.analytics.metrics`: declarative, versioned business and
  engineering metrics with a registry that refuses conflicting definitions.
* :mod:`~datakern.analytics.features`: frozen, reproducible feature snapshots
  with deterministic partitions and sampling metadata.
"""

from __future__ import annotations

from datakern.analytics.expr import AGGREGATIONS, Expr, coalesce, col, count_rows, expr_from_dict, lit, when
from datakern.analytics.lazy import GroupBy, LazyFrame, explain, from_records, optimize, scan
from datakern.analytics.matrix import Matrix

__all__ = [
    "AGGREGATIONS",
    "Expr",
    "GroupBy",
    "LazyFrame",
    "Matrix",
    "coalesce",
    "col",
    "count_rows",
    "explain",
    "expr_from_dict",
    "from_records",
    "lit",
    "optimize",
    "scan",
    "when",
]
