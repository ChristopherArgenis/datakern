"""Portable models and the safe ``state`` flavor used to package them.

A model is any object with ``predict(rows) -> list[dict]``. To be packaged
without pickle it also implements ``to_state() -> JSON`` and a classmethod
``from_state(state)``; the package then stores only a reference to the class
(``module:qualname``) and its JSON state. Loading resolves the class through a
module allowlist, so a package can never name arbitrary code to import.

The built-in models are small, dependency-free and deterministic. They exist so
that the whole lifecycle (training, validation, packaging, serving) works with
the pure-Python core; any model that follows the protocol is packaged the
same way.
"""

from __future__ import annotations

import importlib
import inspect
import math
import random
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from datakern.core.exceptions import ModelError

BUILTIN_MODULE = __name__
Rows = Sequence[Mapping[str, Any]]


@runtime_checkable
class Model(Protocol):
    def predict(self, rows: Rows) -> list[dict[str, Any]]: ...


@runtime_checkable
class StatefulModel(Model, Protocol):
    def to_state(self) -> dict[str, Any]: ...


# --------------------------------------------------------------------------- #
# Class references
# --------------------------------------------------------------------------- #
def model_ref(model: object) -> dict[str, str]:
    cls = type(model)
    if cls.__module__ == "__main__" or "<locals>" in cls.__qualname__:
        raise ModelError(
            f"{cls.__qualname__} must be defined at module level in an importable module to be packaged"
        )
    return {"module": cls.__module__, "qualname": cls.__qualname__}


def _allowed(module: str, prefixes: Iterable[str]) -> bool:
    return any(module == p or module.startswith(p + ".") for p in prefixes if p)


def resolve_model_class(ref: Mapping[str, Any], allowed_modules: Iterable[str] = ()) -> type:
    """Import a model class by reference, enforcing the module allowlist.

    ``datakern.ml.models`` (the built-in models) is always allowed.
    """
    module_name, qualname = ref.get("module"), ref.get("qualname")
    if not isinstance(module_name, str) or not isinstance(qualname, str) or not module_name or not qualname:
        raise ModelError("malformed model reference")
    if not _allowed(module_name, [BUILTIN_MODULE, *allowed_modules]):
        raise ModelError(f"module {module_name!r} is not in the model allowlist")
    if any(part.startswith("_") or not part.isidentifier() for part in qualname.split(".")):
        raise ModelError(f"refusing private or invalid name {qualname!r}")
    target: Any = importlib.import_module(module_name)
    for part in qualname.split("."):
        target = getattr(target, part, None)
        if target is None:
            raise ModelError(f"{module_name}:{qualname} does not exist")
    if not inspect.isclass(target) or target.__module__ != module_name:
        raise ModelError(f"{module_name}:{qualname} is not a class defined in that module")
    if not callable(getattr(target, "from_state", None)) or not callable(getattr(target, "predict", None)):
        raise ModelError(f"{module_name}:{qualname} does not implement from_state()/predict()")
    return target


def model_from_state(ref: Mapping[str, Any], state: Any, allowed_modules: Iterable[str] = ()) -> Model:
    cls = resolve_model_class(ref, allowed_modules)
    model: Model = cls.from_state(state)  # type: ignore[attr-defined]
    return model


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _number(row: Mapping[str, Any], name: str) -> float:
    value = row.get(name)
    if value is None:
        raise ModelError(f"feature {name!r} is missing or null")
    try:
        out = float(value)
    except (TypeError, ValueError):
        raise ModelError(f"feature {name!r} is not numeric: {value!r}") from None
    if math.isnan(out) or math.isinf(out):
        raise ModelError(f"feature {name!r} is not finite")
    return out


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    e = math.exp(z)
    return e / (1.0 + e)


def _standardizer(rows: Rows, features: Sequence[str]) -> tuple[list[float], list[float]]:
    n = len(rows)
    means = [sum(_number(r, f) for r in rows) / n for f in features]
    stds = []
    for f, m in zip(features, means, strict=True):
        var = sum((_number(r, f) - m) ** 2 for r in rows) / max(n - 1, 1)
        stds.append(math.sqrt(var) or 1.0)
    return means, stds


def _check_features(features: Sequence[str]) -> tuple[str, ...]:
    if isinstance(features, str) or not features:
        raise ModelError("features must be a non-empty list of column names")
    if len(set(features)) != len(features):
        raise ModelError("features must be unique")
    return tuple(features)


# --------------------------------------------------------------------------- #
# Built-in models
# --------------------------------------------------------------------------- #
class LogisticRegression:
    """Binary logistic regression trained with full-batch gradient descent.

    Features are standardized with the training mean and standard deviation,
    which become part of the model state. ``predict`` returns
    ``{output: probability, output_label: bool}`` per row.
    """

    def __init__(
        self,
        features: Sequence[str],
        *,
        lr: float = 0.5,
        epochs: int = 300,
        l2: float = 0.0,
        threshold: float = 0.5,
        output: str = "score",
    ) -> None:
        self.features = _check_features(features)
        if lr <= 0 or epochs < 1 or l2 < 0 or not 0 < threshold < 1:
            raise ModelError("invalid hyper-parameters")
        self.lr, self.epochs, self.l2, self.threshold, self.output = lr, int(epochs), l2, threshold, output
        self.weights: list[float] | None = None
        self.bias = 0.0
        self.means: list[float] = []
        self.stds: list[float] = []

    def fit(self, rows: Rows, target: str) -> LogisticRegression:
        if not rows:
            raise ModelError("cannot fit on zero rows")
        self.means, self.stds = _standardizer(rows, self.features)
        xs = [self._x(r) for r in rows]
        ys = [1.0 if bool(r[target]) else 0.0 for r in rows]
        k, n = len(self.features), len(rows)
        w, b = [0.0] * k, 0.0
        for _ in range(self.epochs):
            gw, gb = [0.0] * k, 0.0
            for x, y in zip(xs, ys, strict=True):
                err = _sigmoid(b + sum(wi * xi for wi, xi in zip(w, x, strict=True))) - y
                gb += err
                for j in range(k):
                    gw[j] += err * x[j]
            w = [wi - self.lr * (g / n + self.l2 * wi) for wi, g in zip(w, gw, strict=True)]
            b -= self.lr * gb / n
        self.weights, self.bias = w, b
        return self

    def _x(self, row: Mapping[str, Any]) -> list[float]:
        return [
            (_number(row, f) - m) / s for f, m, s in zip(self.features, self.means, self.stds, strict=True)
        ]

    def predict_proba(self, rows: Rows) -> list[float]:
        if self.weights is None:
            raise ModelError("model is not fitted")
        w, b = self.weights, self.bias
        return [_sigmoid(b + sum(wi * xi for wi, xi in zip(w, self._x(r), strict=True))) for r in rows]

    def predict(self, rows: Rows) -> list[dict[str, Any]]:
        return [
            {self.output: p, f"{self.output}_label": p >= self.threshold} for p in self.predict_proba(rows)
        ]

    def to_state(self) -> dict[str, Any]:
        if self.weights is None:
            raise ModelError("model is not fitted")
        return {
            "features": list(self.features),
            "hyper": {"lr": self.lr, "epochs": self.epochs, "l2": self.l2},
            "threshold": self.threshold,
            "output": self.output,
            "weights": self.weights,
            "bias": self.bias,
            "means": self.means,
            "stds": self.stds,
        }

    @classmethod
    def from_state(cls, state: Mapping[str, Any]) -> LogisticRegression:
        try:
            m = cls(state["features"], threshold=state["threshold"], output=state["output"], **state["hyper"])
            m.weights = [float(v) for v in state["weights"]]
            m.bias = float(state["bias"])
            m.means = [float(v) for v in state["means"]]
            m.stds = [float(v) for v in state["stds"]]
        except (KeyError, TypeError, ValueError) as exc:
            raise ModelError(f"invalid LogisticRegression state: {exc}") from None
        if not len(m.weights) == len(m.means) == len(m.stds) == len(m.features):
            raise ModelError("invalid LogisticRegression state: inconsistent lengths")
        return m


class LinearRegression:
    """Ridge regression solved exactly (normal equations, Gaussian elimination)."""

    def __init__(self, features: Sequence[str], *, l2: float = 0.0, output: str = "prediction") -> None:
        self.features = _check_features(features)
        if l2 < 0:
            raise ModelError("l2 must be >= 0")
        self.l2, self.output = l2, output
        self.coef: list[float] | None = None
        self.intercept = 0.0

    def fit(self, rows: Rows, target: str) -> LinearRegression:
        if not rows:
            raise ModelError("cannot fit on zero rows")
        k = len(self.features)
        xs = [[1.0] + [_number(r, f) for f in self.features] for r in rows]
        ys = [_number(r, target) for r in rows]
        a = [[sum(x[i] * x[j] for x in xs) for j in range(k + 1)] for i in range(k + 1)]
        for i in range(1, k + 1):
            a[i][i] += self.l2
        rhs = [sum(x[i] * y for x, y in zip(xs, ys, strict=True)) for i in range(k + 1)]
        beta = _solve(a, rhs)
        self.intercept, self.coef = beta[0], beta[1:]
        return self

    def predict(self, rows: Rows) -> list[dict[str, Any]]:
        if self.coef is None:
            raise ModelError("model is not fitted")
        return [
            {
                self.output: self.intercept
                + sum(c * _number(r, f) for c, f in zip(self.coef, self.features, strict=True))
            }
            for r in rows
        ]

    def to_state(self) -> dict[str, Any]:
        if self.coef is None:
            raise ModelError("model is not fitted")
        return {
            "features": list(self.features),
            "l2": self.l2,
            "output": self.output,
            "coef": self.coef,
            "intercept": self.intercept,
        }

    @classmethod
    def from_state(cls, state: Mapping[str, Any]) -> LinearRegression:
        try:
            m = cls(state["features"], l2=state["l2"], output=state["output"])
            m.coef = [float(v) for v in state["coef"]]
            m.intercept = float(state["intercept"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ModelError(f"invalid LinearRegression state: {exc}") from None
        if len(m.coef) != len(m.features):
            raise ModelError("invalid LinearRegression state: inconsistent lengths")
        return m


def _solve(a: list[list[float]], b: list[float]) -> list[float]:
    n = len(b)
    m = [[*row, b[i]] for i, row in enumerate(a)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[pivot][col]) < 1e-12:
            raise ModelError("singular system: features are collinear (try l2 > 0)")
        m[col], m[pivot] = m[pivot], m[col]
        for r in range(n):
            if r != col:
                factor = m[r][col] / m[col][col]
                m[r] = [x - factor * y for x, y in zip(m[r], m[col], strict=True)]
    return [m[i][n] / m[i][i] for i in range(n)]


class MajorityClassifier:
    """Baseline: always predicts the training prior (score) and majority class (label)."""

    def __init__(self, *, output: str = "score") -> None:
        self.output = output
        self.prior: float | None = None

    def fit(self, rows: Rows, target: str) -> MajorityClassifier:
        if not rows:
            raise ModelError("cannot fit on zero rows")
        counts = Counter(bool(r[target]) for r in rows)
        self.prior = counts[True] / len(rows)
        return self

    def predict(self, rows: Rows) -> list[dict[str, Any]]:
        if self.prior is None:
            raise ModelError("model is not fitted")
        return [{self.output: self.prior, f"{self.output}_label": self.prior >= 0.5} for _ in rows]

    def to_state(self) -> dict[str, Any]:
        return {"output": self.output, "prior": self.prior}

    @classmethod
    def from_state(cls, state: Mapping[str, Any]) -> MajorityClassifier:
        m = cls(output=state["output"])
        m.prior = float(state["prior"])
        return m


def train_test_split(
    rows: Sequence[Mapping[str, Any]], test_fraction: float = 0.25, *, seed: int = 0
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Deterministic shuffled split (use feature snapshots for entity-stable splits)."""
    if not 0 < test_fraction < 1:
        raise ModelError("test_fraction must be in (0, 1)")
    order = list(range(len(rows)))
    random.Random(seed).shuffle(order)
    cut = round(len(rows) * (1 - test_fraction))
    return [dict(rows[i]) for i in order[:cut]], [dict(rows[i]) for i in order[cut:]]


__all__ = [
    "LinearRegression",
    "LogisticRegression",
    "MajorityClassifier",
    "Model",
    "StatefulModel",
    "model_from_state",
    "model_ref",
    "resolve_model_class",
    "train_test_split",
]
