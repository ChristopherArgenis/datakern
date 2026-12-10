"""Remote pipeline steps of the prototype.

Functions that run on containers or serverless are shipped *by reference*
(``module:qualname``), so they live at module level in an importable module,
take JSON-friendly arguments and return JSON-friendly values.
"""

from __future__ import annotations

from typing import Any


def engagement_features(load: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Stateless feature engineering: a good fit for serverless."""
    out = []
    for row in load:
        sessions = row["session_count"]
        bucket = "dormant" if sessions == 0 else "casual" if sessions < 5 else "engaged"
        out.append({"user_id": row["user_id"], "bucket": bucket, "churned": row["churn_probability"] >= 0.5})
    return out


def fit_churn_model(features: list[dict[str, Any]]) -> dict[str, Any]:
    """'Training' (per-bucket churn rate with Laplace smoothing): runs in a container."""
    counts: dict[str, list[int]] = {}
    for row in features:
        churned, total = counts.setdefault(row["bucket"], [0, 0])
        counts[row["bucket"]] = [churned + int(row["churned"]), total + 1]
    rates = {bucket: round((c + 1) / (n + 2), 4) for bucket, (c, n) in sorted(counts.items())}
    return {"model": "bucket_rate", "version": "1.0.0", "churn_rate": rates, "n": len(features)}
