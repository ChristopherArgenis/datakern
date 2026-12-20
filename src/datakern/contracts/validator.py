"""Row-level contract validation.

Validation never raises on bad *data*: it returns a :class:`ValidationReport`
listing every violation (up to ``max_violations``). Use
:meth:`ValidationReport.raise_for_violations` or :func:`enforce` to turn a
failing report into a :class:`~datakern.core.exceptions.ContractViolationError`.
"""

from __future__ import annotations

import functools
import math
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

from datakern._canonical import canonical_json
from datakern._tabular import Records, to_records
from datakern.contracts.schema import Contract, Field, Schema
from datakern.contracts.types import check_value, unwrap_scalar
from datakern.core.exceptions import ContractViolationError, SerializationError

# Violation codes (in addition to those defined in ``types``).
INVALID_INPUT = "invalid_input"
MISSING_FIELD = "missing_field"
UNEXPECTED_FIELD = "unexpected_field"
NULL_VALUE = "null_value"
NAN_VALUE = "nan_value"
BELOW_MIN = "below_min"
ABOVE_MAX = "above_max"
INCOMPARABLE = "incomparable_bound"
NOT_ALLOWED = "value_not_allowed"
PATTERN_MISMATCH = "pattern_mismatch"
DUPLICATE_VALUE = "duplicate_value"

_REPR_LIMIT = 80


def _short_repr(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= _REPR_LIMIT else text[: _REPR_LIMIT - 3] + "..."


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    field: str | None = None
    row: int | None = None

    def __str__(self) -> str:
        where = []
        if self.row is not None:
            where.append(f"row {self.row}")
        if self.field is not None:
            where.append(f"field {self.field!r}")
        prefix = f"[{', '.join(where)}] " if where else ""
        return f"{prefix}{self.code}: {self.message}"

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "field": self.field, "row": self.row}


@dataclass
class ValidationReport:
    contract_id: str | None
    version: str | None
    row_count: int
    violations: list[Violation] = field(default_factory=list)
    violation_count: int = 0
    max_violations: int = 1000

    @property
    def ok(self) -> bool:
        return self.violation_count == 0

    @property
    def truncated(self) -> bool:
        return self.violation_count > len(self.violations)

    def __bool__(self) -> bool:
        return self.ok

    def add(self, violation: Violation) -> None:
        self.violation_count += 1
        if len(self.violations) < self.max_violations:
            self.violations.append(violation)

    def counts_by_code(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for v in self.violations:
            counts[v.code] = counts.get(v.code, 0) + 1
        return counts

    def summary(self, limit: int = 10) -> str:
        label = f"{self.contract_id}@{self.version}" if self.contract_id else "schema"
        if self.ok:
            return f"{label}: OK ({self.row_count} rows)"
        lines = [f"{label}: {self.violation_count} violation(s) in {self.row_count} rows"]
        lines += [f"  - {v}" for v in self.violations[:limit]]
        hidden = self.violation_count - min(limit, len(self.violations))
        if hidden > 0:
            lines.append(f"  ... and {hidden} more")
        return "\n".join(lines)

    def raise_for_violations(self) -> None:
        if not self.ok:
            raise ContractViolationError(self.summary(), report=self)

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "version": self.version,
            "row_count": self.row_count,
            "ok": self.ok,
            "violation_count": self.violation_count,
            "violations": [v.to_dict() for v in self.violations],
        }


def _resolve(target: Contract | Schema) -> tuple[Schema, str | None, str | None]:
    if isinstance(target, Contract):
        return target.schema, target.contract_id, target.version
    if isinstance(target, Schema):
        return target, None, None
    raise TypeError(f"expected a Contract or Schema, got {type(target).__name__}")


def validate(
    data: Any,
    contract: Contract | Schema,
    *,
    max_violations: int = 1000,
) -> ValidationReport:
    """Validate tabular ``data`` against a contract (or bare schema)."""
    schema, contract_id, version = _resolve(contract)
    try:
        records = to_records(data)
    except TypeError as exc:
        report = ValidationReport(contract_id, version, 0, max_violations=max_violations)
        report.add(Violation(INVALID_INPUT, str(exc)))
        return report

    report = ValidationReport(contract_id, version, len(records), max_violations=max_violations)
    _validate_records(records, schema, report)
    return report


def _validate_records(records: Records, schema: Schema, report: ValidationReport) -> None:
    declared = {f.name for f in schema.fields}
    patterns = {f.name: re.compile(f.pattern) for f in schema.fields if f.pattern is not None}
    allowed = {f.name: _allowed_set(f) for f in schema.fields if f.allowed_values is not None}
    seen: dict[str, set[str]] = {f.name: set() for f in schema.fields if f.unique}

    for index, row in enumerate(records):
        if schema.strict_mode:
            for key in row:
                if key not in declared:
                    report.add(
                        Violation(UNEXPECTED_FIELD, "column is not declared in the contract", str(key), index)
                    )
        for f in schema.fields:
            if f.name not in row:
                if schema.strict_mode or not f.nullable:
                    report.add(Violation(MISSING_FIELD, "required column is absent", f.name, index))
                continue
            value = unwrap_scalar(row[f.name])
            if value is None:
                if not f.nullable:
                    report.add(Violation(NULL_VALUE, "null in a non-nullable field", f.name, index))
                continue
            _check_field(f, value, index, report, patterns, allowed, seen)


def _allowed_set(f: Field) -> set[str]:
    assert f.allowed_values is not None
    return {canonical_json(v) for v in f.allowed_values}


def _check_field(
    f: Field,
    value: Any,
    row: int,
    report: ValidationReport,
    patterns: dict[str, re.Pattern[str]],
    allowed: dict[str, set[str]],
    seen: dict[str, set[str]],
) -> None:
    problem = check_value(f.type, value)
    if problem is not None:
        code, message = problem
        report.add(Violation(code, f"{message} ({_short_repr(value)})", f.name, row))
        return

    if isinstance(value, float) and math.isnan(value):
        if not f.allow_nan:
            report.add(Violation(NAN_VALUE, "NaN is not allowed", f.name, row))
        return  # NaN cannot be range-checked or compared for uniqueness.

    if f.min is not None or f.max is not None:
        try:
            if f.min is not None and value < f.min:
                report.add(Violation(BELOW_MIN, f"{_short_repr(value)} < min {f.min!r}", f.name, row))
            if f.max is not None and value > f.max:
                report.add(Violation(ABOVE_MAX, f"{_short_repr(value)} > max {f.max!r}", f.name, row))
        except TypeError:
            report.add(
                Violation(INCOMPARABLE, f"cannot compare {_short_repr(value)} with bounds", f.name, row)
            )

    if f.name in patterns and patterns[f.name].fullmatch(value) is None:
        report.add(
            Violation(PATTERN_MISMATCH, f"{_short_repr(value)} does not match /{f.pattern}/", f.name, row)
        )

    if f.name in allowed or f.name in seen:
        try:
            key = canonical_json(value)
        except SerializationError as exc:  # pragma: no cover - check_value already guards
            report.add(Violation(INVALID_INPUT, str(exc), f.name, row))
            return
        if f.name in allowed and key not in allowed[f.name]:
            report.add(Violation(NOT_ALLOWED, f"{_short_repr(value)} is not an allowed value", f.name, row))
        if f.name in seen:
            if key in seen[f.name]:
                report.add(Violation(DUPLICATE_VALUE, f"duplicate {_short_repr(value)}", f.name, row))
            else:
                seen[f.name].add(key)


def enforce(data: Any, contract: Contract | Schema) -> Records:
    """Validate and return the records, raising on any violation."""
    schema, contract_id, version = _resolve(contract)
    try:
        records = to_records(data)
    except TypeError as exc:
        report = ValidationReport(contract_id, version, 0)
        report.add(Violation(INVALID_INPUT, str(exc)))
        raise ContractViolationError(report.summary(), report=report) from exc
    report = ValidationReport(contract_id, version, len(records))
    _validate_records(records, schema, report)
    report.raise_for_violations()
    return records


F = TypeVar("F", bound=Callable[..., Any])


def validate_io(
    *, input: Contract | Schema | None = None, output: Contract | Schema | None = None
) -> Callable[[F], F]:
    """Decorator enforcing contracts at a function's boundaries.

    ``input`` is checked against the first positional argument, ``output``
    against the return value::

        @validate_io(input=raw_contract, output=clean_contract)
        def clean(rows): ...
    """

    def decorator(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            if input is not None:
                if not args:
                    raise TypeError(f"{fn.__name__}: input contract needs a positional argument")
                enforce(args[0], input)
            result = fn(*args, **kwargs)
            if output is not None:
                enforce(result, output)
            return result

        wrapper.__datakern_contracts__ = {"input": input, "output": output}  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    return decorator
