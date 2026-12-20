"""Benchmarking and validation gates that run before a model is registered (Layer 3).

The statistics are implemented in pure Python:

* **Evaluation metrics**: accuracy, precision, recall, F1, ROC AUC, log loss,
  Brier score, MSE, RMSE, MAE and R².
* **Data drift**: population stability index (PSI) for numeric and categorical
  features, two-sample Kolmogorov-Smirnov test.
* **Concept drift**: one-sided two-proportion z-test on error rates (labels) or
  Welch's test on absolute errors (regression), comparing the model on its
  holdout against fresh labeled data; :class:`PageHinkley` does the same online.
* **Statistical degradation**: paired bootstrap confidence interval of the
  metric difference between the candidate and the current champion.
* **Technical performance**: latency percentiles and throughput of ``predict``.

A :class:`ValidationSuite` runs a list of checks and returns a
:class:`ValidationReport` bound to the candidate's fingerprint; the model
registry refuses to register a package without a passing report for it.
"""

from __future__ import annotations

import bisect
import math
import random
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from datakern._canonical import fingerprint
from datakern.core.exceptions import ModelError, ModelValidationError

Rows = Sequence[Mapping[str, Any]]


class Predicts(Protocol):
    def predict(self, rows: Rows) -> list[dict[str, Any]]: ...


# --------------------------------------------------------------------------- #
# Basic statistics
# --------------------------------------------------------------------------- #
def normal_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _mean(xs: Sequence[float]) -> float:
    return sum(xs) / len(xs)


def _var(xs: Sequence[float]) -> float:
    m = _mean(xs)
    return sum((x - m) ** 2 for x in xs) / max(len(xs) - 1, 1)


def _quantile(sorted_xs: Sequence[float], q: float) -> float:
    if not sorted_xs:
        raise ModelError("quantile of an empty sample")
    pos = (len(sorted_xs) - 1) * q
    lo = math.floor(pos)
    hi = min(lo + 1, len(sorted_xs) - 1)
    return sorted_xs[lo] + (sorted_xs[hi] - sorted_xs[lo]) * (pos - lo)


def _is_numeric(values: Iterable[Any]) -> bool:
    return all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values)


def _is_binary(labels: Iterable[Any]) -> bool:
    """Booleans, or integers that are all 0 or 1 (a common encoding of binary labels)."""
    return all(isinstance(v, bool) or (isinstance(v, int) and v in (0, 1)) for v in labels)


def psi(reference: Sequence[Any], current: Sequence[Any], *, bins: int = 10, eps: float = 1e-4) -> float:
    """Population stability index of ``current`` against ``reference``.

    Numeric samples use ``bins`` quantile bins of the reference; anything else
    is treated as categorical (categories unseen in the reference share one
    bucket). Nulls are their own bucket. Rule of thumb: < 0.1 stable,
    0.1 to 0.25 moderate shift, > 0.25 major shift.
    """
    ref = list(reference)
    cur = list(current)
    if not ref or not cur:
        raise ModelError("psi needs two non-empty samples")
    ref_vals = [v for v in ref if v is not None]
    cur_vals = [v for v in cur if v is not None]
    if ref_vals and _is_numeric(ref_vals) and _is_numeric(cur_vals):
        ordered = sorted(float(v) for v in ref_vals)
        edges = sorted({_quantile(ordered, i / bins) for i in range(1, bins)})

        def bucket(v: Any) -> Any:
            return "<null>" if v is None else bisect.bisect_right(edges, float(v))

    else:
        seen = {v for v in ref_vals}

        def bucket(v: Any) -> Any:
            if v is None:
                return "<null>"
            return v if v in seen else "<unseen>"

    rc = Counter(bucket(v) for v in ref)
    cc = Counter(bucket(v) for v in cur)
    total = 0.0
    for key in set(rc) | set(cc):
        r = max(rc[key] / len(ref), eps)
        c = max(cc[key] / len(cur), eps)
        total += (c - r) * math.log(c / r)
    return total


def ks_2samp(a: Sequence[float], b: Sequence[float]) -> tuple[float, float]:
    """Two-sample Kolmogorov-Smirnov statistic and asymptotic two-sided p-value."""
    xs = sorted(float(v) for v in a if v is not None)
    ys = sorted(float(v) for v in b if v is not None)
    n, m = len(xs), len(ys)
    if not n or not m:
        raise ModelError("ks_2samp needs two non-empty samples")
    d = 0.0
    for v in set(xs) | set(ys):
        d = max(d, abs(bisect.bisect_right(xs, v) / n - bisect.bisect_right(ys, v) / m))
    en = math.sqrt(n * m / (n + m))
    lam = (en + 0.12 + 0.11 / en) * d
    if lam < 1e-3:
        return d, 1.0
    p = 2.0 * sum((-1) ** (k - 1) * math.exp(-2.0 * k * k * lam * lam) for k in range(1, 101))
    return d, min(max(p, 0.0), 1.0)


def two_proportion_ztest(k1: int, n1: int, k2: int, n2: int) -> tuple[float, float]:
    """One-sided test that proportion 2 is greater than proportion 1: ``(z, p)``."""
    if n1 <= 0 or n2 <= 0:
        raise ModelError("two_proportion_ztest needs non-empty samples")
    p1, p2 = k1 / n1, k2 / n2
    pooled = (k1 + k2) / (n1 + n2)
    se = math.sqrt(pooled * (1 - pooled) * (1 / n1 + 1 / n2))
    if se == 0:
        return 0.0, 1.0 if p2 <= p1 else 0.0
    z = (p2 - p1) / se
    return z, 1.0 - normal_cdf(z)


def welch_test(a: Sequence[float], b: Sequence[float]) -> tuple[float, float]:
    """One-sided test that mean(b) > mean(a) (normal approximation): ``(t, p)``."""
    if len(a) < 2 or len(b) < 2:
        raise ModelError("welch_test needs at least two values per sample")
    se = math.sqrt(_var(a) / len(a) + _var(b) / len(b))
    if se == 0:
        return 0.0, 1.0 if _mean(b) <= _mean(a) else 0.0
    t = (_mean(b) - _mean(a)) / se
    return t, 1.0 - normal_cdf(t)


class PageHinkley:
    """Online change detector for an increase in the mean of a stream (e.g. errors).

    ``update(x)`` returns True when the cumulative deviation above the running
    mean exceeds ``threshold``; the detector then resets. ``delta`` is the
    tolerated drift per sample: about half the smallest change worth
    detecting (the default suits 0/1 error streams and shifts of ~0.1).
    """

    def __init__(self, *, delta: float = 0.05, threshold: float = 20.0, min_samples: int = 30) -> None:
        if threshold <= 0 or delta < 0 or min_samples < 1:
            raise ModelError("invalid Page-Hinkley parameters")
        self.delta, self.threshold, self.min_samples = delta, threshold, min_samples
        self.reset()

    def reset(self) -> None:
        self.n = 0
        self.mean = 0.0
        self.cumulative = 0.0
        self.minimum = 0.0

    def update(self, x: float) -> bool:
        self.n += 1
        self.mean += (x - self.mean) / self.n
        self.cumulative += x - self.mean - self.delta
        self.minimum = min(self.minimum, self.cumulative)
        if self.n >= self.min_samples and self.cumulative - self.minimum > self.threshold:
            self.reset()
            return True
        return False


# --------------------------------------------------------------------------- #
# Evaluation metrics
# --------------------------------------------------------------------------- #
def _labels(scores: Sequence[Any], threshold: float = 0.5) -> list[bool]:
    return [bool(s) if isinstance(s, bool) else float(s) >= threshold for s in scores]


def _truth(y: Sequence[Any]) -> list[bool]:
    return [bool(v) for v in y]


def accuracy(y: Sequence[Any], s: Sequence[Any]) -> float:
    pred = _labels(s)
    return sum(p == t for p, t in zip(pred, _truth(y), strict=True)) / len(pred)


def _confusion(y: Sequence[Any], s: Sequence[Any]) -> tuple[int, int, int]:
    tp = fp = fn = 0
    for p, t in zip(_labels(s), _truth(y), strict=True):
        tp += p and t
        fp += p and not t
        fn += t and not p
    return tp, fp, fn


def precision(y: Sequence[Any], s: Sequence[Any]) -> float:
    tp, fp, _ = _confusion(y, s)
    return tp / (tp + fp) if tp + fp else 0.0


def recall(y: Sequence[Any], s: Sequence[Any]) -> float:
    tp, _, fn = _confusion(y, s)
    return tp / (tp + fn) if tp + fn else 0.0


def f1(y: Sequence[Any], s: Sequence[Any]) -> float:
    p, r = precision(y, s), recall(y, s)
    return 2 * p * r / (p + r) if p + r else 0.0


def roc_auc(y: Sequence[Any], s: Sequence[Any]) -> float:
    """Probability that a random positive scores above a random negative (ties count half)."""
    truth = _truth(y)
    pos = sum(truth)
    neg = len(truth) - pos
    if not pos or not neg:
        raise ModelError("roc_auc needs both classes")
    order = sorted(range(len(s)), key=lambda i: float(s[i]))
    rank_sum = 0.0
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and float(s[order[j + 1]]) == float(s[order[i]]):
            j += 1
        avg_rank = (i + j) / 2 + 1
        rank_sum += sum(avg_rank for k in range(i, j + 1) if truth[order[k]])
        i = j + 1
    return (rank_sum - pos * (pos + 1) / 2) / (pos * neg)


def log_loss(y: Sequence[Any], s: Sequence[Any]) -> float:
    eps = 1e-12
    total = 0.0
    for t, p in zip(_truth(y), s, strict=True):
        q = min(max(float(p), eps), 1 - eps)
        total -= math.log(q if t else 1 - q)
    return total / len(s)


def brier(y: Sequence[Any], s: Sequence[Any]) -> float:
    return sum((float(p) - float(t)) ** 2 for t, p in zip(_truth(y), s, strict=True)) / len(s)


def mse(y: Sequence[Any], s: Sequence[Any]) -> float:
    return sum((float(p) - float(t)) ** 2 for t, p in zip(y, s, strict=True)) / len(s)


def rmse(y: Sequence[Any], s: Sequence[Any]) -> float:
    return math.sqrt(mse(y, s))


def mae(y: Sequence[Any], s: Sequence[Any]) -> float:
    return sum(abs(float(p) - float(t)) for t, p in zip(y, s, strict=True)) / len(s)


def r2(y: Sequence[Any], s: Sequence[Any]) -> float:
    ys = [float(v) for v in y]
    m = _mean(ys)
    ss_tot = sum((v - m) ** 2 for v in ys)
    ss_res = sum((float(p) - t) ** 2 for t, p in zip(ys, s, strict=True))
    return 1 - ss_res / ss_tot if ss_tot else 0.0


@dataclass(frozen=True, repr=False)
class MetricSpec:
    fn: Callable[[Sequence[Any], Sequence[Any]], float]
    higher_is_better: bool
    task: str  # "classification" | "regression"

    def __repr__(self) -> str:
        direction = "higher" if self.higher_is_better else "lower"
        return f"{self.task}, {direction} is better"


METRICS: dict[str, MetricSpec] = {
    "accuracy": MetricSpec(accuracy, True, "classification"),
    "precision": MetricSpec(precision, True, "classification"),
    "recall": MetricSpec(recall, True, "classification"),
    "f1": MetricSpec(f1, True, "classification"),
    "roc_auc": MetricSpec(roc_auc, True, "classification"),
    "log_loss": MetricSpec(log_loss, False, "classification"),
    "brier": MetricSpec(brier, False, "classification"),
    "mse": MetricSpec(mse, False, "regression"),
    "rmse": MetricSpec(rmse, False, "regression"),
    "mae": MetricSpec(mae, False, "regression"),
    "r2": MetricSpec(r2, True, "regression"),
}


def metric_spec(name: str) -> MetricSpec:
    try:
        return METRICS[name]
    except KeyError:
        raise ModelError(f"unknown metric {name!r}; choose from {sorted(METRICS)}") from None


def score(metric: str, y: Sequence[Any], s: Sequence[Any]) -> float:
    if len(y) != len(s) or not y:
        raise ModelError("score needs equally long, non-empty label and score lists")
    return metric_spec(metric).fn(y, s)


def bootstrap_difference(
    metric: str,
    y: Sequence[Any],
    candidate: Sequence[Any],
    baseline: Sequence[Any],
    *,
    n_boot: int = 400,
    confidence: float = 0.95,
    seed: int = 0,
) -> tuple[float, float, float]:
    """Paired bootstrap of ``metric(candidate) - metric(baseline)``: ``(diff, low, high)``.

    The sign is flipped for lower-is-better metrics, so a positive difference
    always means the candidate is better.
    """
    spec = metric_spec(metric)
    sign = 1.0 if spec.higher_is_better else -1.0
    n = len(y)
    diff = sign * (spec.fn(y, candidate) - spec.fn(y, baseline))
    rng = random.Random(seed)
    diffs = []
    for _ in range(n_boot):
        idx = [rng.randrange(n) for _ in range(n)]
        yy = [y[i] for i in idx]
        try:
            diffs.append(
                sign * (spec.fn(yy, [candidate[i] for i in idx]) - spec.fn(yy, [baseline[i] for i in idx]))
            )
        except ModelError:  # e.g. a resample with a single class for roc_auc
            continue
    if len(diffs) < n_boot // 2:
        raise ModelError("bootstrap failed: too many degenerate resamples")
    diffs.sort()
    alpha = (1 - confidence) / 2
    return diff, _quantile(diffs, alpha), _quantile(diffs, 1 - alpha)


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #
@dataclass
class CheckResult:
    name: str
    kind: str
    passed: bool
    value: float | None = None
    threshold: float | None = None
    details: dict[str, Any] = field(default_factory=dict)
    skipped: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "passed": self.passed,
            "value": self.value,
            "threshold": self.threshold,
            "details": self.details,
            "skipped": self.skipped,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CheckResult:
        return cls(**dict(data))


@dataclass
class EvalContext:
    candidate: Predicts
    data: list[dict[str, Any]]
    label: str
    score: str
    champion: Predicts | None = None
    reference: list[dict[str, Any]] | None = None
    current: list[dict[str, Any]] | None = None
    _cache: dict[Any, list[Any]] = field(default_factory=dict)

    def scores(self, model: Predicts, rows: Sequence[Mapping[str, Any]], key: str) -> list[Any]:
        if key not in self._cache:
            out = model.predict([self._inputs_for(model, r) for r in rows])
            if len(out) != len(rows):
                raise ModelError(f"model returned {len(out)} predictions for {len(rows)} rows")
            try:
                self._cache[key] = [o[self.score] for o in out]
            except KeyError:
                raise ModelError(f"predictions have no column {self.score!r}") from None
        return self._cache[key]

    def _inputs_for(self, model: Predicts, row: Mapping[str, Any]) -> dict[str, Any]:
        """The label never reaches a model (no leakage). A packaged model sees only the
        columns its input contract declares, so a champion and a candidate with an
        extra input column can be scored on the same rows."""
        contract = getattr(model, "contract", None)
        declared = getattr(getattr(getattr(contract, "input", None), "schema", None), "names", None)
        if declared is not None:
            keep = set(declared) - {self.label}
            return {k: v for k, v in row.items() if k in keep}
        return {k: v for k, v in row.items() if k != self.label}

    def labels(self, rows: Sequence[Mapping[str, Any]]) -> list[Any]:
        try:
            return [r[self.label] for r in rows]
        except KeyError:
            raise ModelError(f"evaluation rows have no label column {self.label!r}") from None


class Check:
    kind = "check"

    def run(self, ctx: EvalContext) -> CheckResult:  # pragma: no cover - interface
        raise NotImplementedError


@dataclass
class MetricFloor(Check):
    """Absolute performance bound on the evaluation data."""

    metric: str
    min: float | None = None
    max: float | None = None
    kind = "performance"

    def run(self, ctx: EvalContext) -> CheckResult:
        value = score(self.metric, ctx.labels(ctx.data), ctx.scores(ctx.candidate, ctx.data, "candidate"))
        ok = (self.min is None or value >= self.min) and (self.max is None or value <= self.max)
        bound = self.min if self.min is not None else self.max
        return CheckResult(
            f"{self.metric}_bound", self.kind, ok, value, bound, {"min": self.min, "max": self.max}
        )


@dataclass
class NoDegradation(Check):
    """The candidate is not statistically worse than the champion by more than ``tolerance``.

    Fails only when the whole bootstrap interval of the difference lies below
    zero *and* the observed difference is worse than ``-tolerance``: noise alone
    never blocks a model, and a real but tolerable regression does not either.
    """

    metric: str
    tolerance: float = 0.0
    confidence: float = 0.95
    n_boot: int = 400
    seed: int = 0
    kind = "degradation"

    def run(self, ctx: EvalContext) -> CheckResult:
        name = f"no_degradation_{self.metric}"
        if ctx.champion is None:
            return CheckResult(name, self.kind, True, skipped=True, details={"reason": "no champion"})
        y = ctx.labels(ctx.data)
        cand = ctx.scores(ctx.candidate, ctx.data, "candidate")
        champ = ctx.scores(ctx.champion, ctx.data, "champion")
        diff, low, high = bootstrap_difference(
            self.metric, y, cand, champ, n_boot=self.n_boot, confidence=self.confidence, seed=self.seed
        )
        significant = high < 0
        ok = not (significant and diff < -self.tolerance)
        spec = metric_spec(self.metric)
        return CheckResult(
            name,
            self.kind,
            ok,
            diff,
            -self.tolerance,
            {
                "candidate": spec.fn(y, cand),
                "champion": spec.fn(y, champ),
                "ci": [low, high],
                "confidence": self.confidence,
                "significant": significant,
            },
        )


@dataclass
class DataDrift(Check):
    """Feature distributions of ``current`` against ``reference`` (training) data."""

    features: Sequence[str]
    psi_max: float = 0.2
    ks_alpha: float | None = None
    bins: int = 10
    kind = "data_drift"

    def run(self, ctx: EvalContext) -> CheckResult:
        if ctx.reference is None or ctx.current is None:
            return CheckResult(
                "data_drift", self.kind, True, skipped=True, details={"reason": "no reference/current data"}
            )
        per_feature: dict[str, Any] = {}
        drifted = []
        worst = 0.0
        for f in self.features:
            ref = [r.get(f) for r in ctx.reference]
            cur = [r.get(f) for r in ctx.current]
            value = psi(ref, cur, bins=self.bins)
            entry: dict[str, Any] = {"psi": value}
            bad = value > self.psi_max
            ref_n = [v for v in ref if v is not None]
            cur_n = [v for v in cur if v is not None]
            if ref_n and cur_n and _is_numeric(ref_n) and _is_numeric(cur_n):
                d, p = ks_2samp(ref_n, cur_n)
                entry.update(ks=d, ks_p=p)
                if self.ks_alpha is not None and p < self.ks_alpha:
                    bad = True
            per_feature[f] = entry
            worst = max(worst, value)
            if bad:
                drifted.append(f)
        return CheckResult(
            "data_drift",
            self.kind,
            not drifted,
            worst,
            self.psi_max,
            {"features": per_feature, "drifted": drifted},
        )


@dataclass
class ConceptDrift(Check):
    """Does the model err more on fresh labeled data than on its holdout?

    Classification (labels are booleans or 0/1 integers): one-sided
    two-proportion z-test on error rates. Regression: one-sided Welch test
    on absolute errors. Fails when the
    increase is significant at ``alpha`` and larger than ``min_effect``.
    """

    alpha: float = 0.01
    min_effect: float = 0.02
    threshold: float = 0.5
    kind = "concept_drift"

    def run(self, ctx: EvalContext) -> CheckResult:
        if not ctx.current or any(ctx.label not in r for r in ctx.current):
            return CheckResult(
                "concept_drift", self.kind, True, skipped=True, details={"reason": "no labeled current data"}
            )
        y_ref, s_ref = ctx.labels(ctx.data), ctx.scores(ctx.candidate, ctx.data, "candidate")
        y_cur, s_cur = ctx.labels(ctx.current), ctx.scores(ctx.candidate, ctx.current, "candidate_current")
        if _is_binary(y_ref + y_cur):
            e_ref = [p != t for p, t in zip(_labels(s_ref, self.threshold), y_ref, strict=True)]
            e_cur = [p != t for p, t in zip(_labels(s_cur, self.threshold), y_cur, strict=True)]
            stat, p = two_proportion_ztest(sum(e_ref), len(e_ref), sum(e_cur), len(e_cur))
            before, after, test = sum(e_ref) / len(e_ref), sum(e_cur) / len(e_cur), "two_proportion_z"
        else:
            a_ref = [abs(float(s) - float(t)) for s, t in zip(s_ref, y_ref, strict=True)]
            a_cur = [abs(float(s) - float(t)) for s, t in zip(s_cur, y_cur, strict=True)]
            stat, p = welch_test(a_ref, a_cur)
            before, after, test = _mean(a_ref), _mean(a_cur), "welch"
        effect = after - before
        ok = not (p < self.alpha and effect > self.min_effect)
        return CheckResult(
            "concept_drift",
            self.kind,
            ok,
            p,
            self.alpha,
            {
                "test": test,
                "statistic": stat,
                "error_holdout": before,
                "error_current": after,
                "effect": effect,
            },
        )


@dataclass
class LatencyBudget(Check):
    """Latency percentiles of ``predict`` on batches of ``batch_size`` rows."""

    p95_ms: float
    p99_ms: float | None = None
    batch_size: int = 1
    samples: int = 200
    warmup: int = 10
    seed: int = 0
    kind = "performance"

    def run(self, ctx: EvalContext) -> CheckResult:
        if not ctx.data:
            raise ModelError("latency check needs evaluation rows")
        rng = random.Random(self.seed)
        timings = []
        for i in range(self.warmup + self.samples):
            batch = [
                ctx._inputs_for(ctx.candidate, ctx.data[rng.randrange(len(ctx.data))])
                for _ in range(self.batch_size)
            ]
            t0 = time.perf_counter()
            ctx.candidate.predict(batch)
            if i >= self.warmup:
                timings.append((time.perf_counter() - t0) * 1000)
        timings.sort()
        p50, p95, p99 = (_quantile(timings, q) for q in (0.5, 0.95, 0.99))
        ok = p95 <= self.p95_ms and (self.p99_ms is None or p99 <= self.p99_ms)
        return CheckResult(
            "latency",
            self.kind,
            ok,
            p95,
            self.p95_ms,
            {
                "p50_ms": p50,
                "p95_ms": p95,
                "p99_ms": p99,
                "batch_size": self.batch_size,
                "throughput_rows_s": self.batch_size * 1000 / _mean(timings) if _mean(timings) else None,
            },
        )


# --------------------------------------------------------------------------- #
# Suite and report
# --------------------------------------------------------------------------- #
@dataclass
class ValidationReport:
    subject: str | None
    results: list[CheckResult]
    created_at: float = 0.0

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    @property
    def failures(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed]

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.to_dict())

    def to_dict(self) -> dict[str, Any]:
        return {
            "subject": self.subject,
            "passed": self.passed,
            "created_at": self.created_at,
            "results": [r.to_dict() for r in self.results],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ValidationReport:
        report = cls(data["subject"], [CheckResult.from_dict(r) for r in data["results"]], data["created_at"])
        if report.passed != data.get("passed", report.passed):
            raise ModelError("validation report is inconsistent: 'passed' does not match its results")
        return report

    def summary(self) -> str:
        lines = []
        for r in self.results:
            mark = "skip" if r.skipped else ("PASS" if r.passed else "FAIL")
            value = "" if r.value is None else f" {r.value:.4g}"
            bound = "" if r.threshold is None else f" (threshold {r.threshold:.4g})"
            lines.append(f"[{mark}] {r.name}{value}{bound}")
        return "\n".join(lines)

    def raise_for_failures(self) -> ValidationReport:
        if not self.passed:
            names = ", ".join(r.name for r in self.failures)
            raise ModelValidationError(f"validation failed: {names}\n{self.summary()}", report=self)
        return self


@dataclass
class ValidationSuite:
    label: str
    checks: Sequence[Check]
    score: str = "score"

    def run(
        self,
        candidate: Predicts,
        data: Rows,
        *,
        champion: Predicts | None = None,
        reference: Rows | None = None,
        current: Rows | None = None,
    ) -> ValidationReport:
        """Run every check. ``data`` is the labeled holdout; ``reference`` the
        training inputs and ``current`` recent (optionally labeled) inputs."""
        if not data:
            raise ModelError("validation needs labeled evaluation rows")
        ctx = EvalContext(
            candidate,
            [dict(r) for r in data],
            self.label,
            self.score,
            champion,
            None if reference is None else [dict(r) for r in reference],
            None if current is None else [dict(r) for r in current],
        )
        results = [check.run(ctx) for check in self.checks]
        return ValidationReport(getattr(candidate, "fingerprint", None), results, time.time())


__all__ = [
    "METRICS",
    "Check",
    "CheckResult",
    "ConceptDrift",
    "DataDrift",
    "LatencyBudget",
    "MetricFloor",
    "NoDegradation",
    "PageHinkley",
    "ValidationReport",
    "ValidationSuite",
    "bootstrap_difference",
    "ks_2samp",
    "psi",
    "score",
    "two_proportion_ztest",
    "welch_test",
]
