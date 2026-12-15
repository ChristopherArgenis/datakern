"""Column expressions for lazy transformations, metrics and feature sets.

Expressions are immutable trees built with ordinary Python operators::

    from datakern.analytics import col, lit, when

    revenue = (col("price") * col("qty")).alias("revenue")
    big = (col("country") == "MX") & (col("amount") > 100)
    tier = when(col("amount") > 1000).then("gold").otherwise("std").alias("tier")

Semantics (deterministic, SQL-like):

* **Nulls propagate**: arithmetic, comparisons and functions on a null give
  null. ``&``/``|`` use three-valued logic; a filter keeps a row only when its
  predicate is exactly ``True``. Test for nulls with :meth:`Expr.is_null`.
* **Division by zero gives null** rather than raising or producing ``inf``.
* Comparing incompatible types (``"a" < 1``) raises :class:`ExpressionError`.
* **Aggregations** (``sum``, ``mean``, …) skip nulls. ``sum`` of nothing is
  ``0``; ``mean``/``min``/``max``/``median``/``quantile`` of nothing is null;
  ``std``/``var`` are sample statistics (null with fewer than two values).

Every expression has a canonical :meth:`~Expr.to_dict` form (round-trips
through :func:`expr_from_dict`, never ``eval``) and a :attr:`~Expr.fingerprint`,
so plans, metrics and feature sets can be hashed and versioned.
"""

from __future__ import annotations

import datetime as _dt
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from decimal import Decimal
from typing import Any

from datakern._canonical import denormalize, fingerprint, normalize
from datakern.core.exceptions import ExpressionError

Row = Mapping[str, Any]
Fn = Callable[[Row], Any]


class GroupRow(dict[str, Any]):
    """Evaluation context of an aggregation: the group's key values plus its rows."""

    __slots__ = ("rows",)

    def __init__(self, keys: Mapping[str, Any], rows: Sequence[Row]) -> None:
        super().__init__(keys)
        self.rows = rows


# --------------------------------------------------------------------------- #
# Base class
# --------------------------------------------------------------------------- #
class Expr:
    """An immutable expression tree node."""

    __slots__ = ("_fn",)
    _fn: Fn

    # -- structure (implemented by subclasses) ---------------------------------
    def children(self) -> tuple[Expr, ...]:
        return ()

    def to_dict(self) -> dict[str, Any]:  # pragma: no cover - abstract
        raise NotImplementedError

    def _build(self) -> Fn:  # pragma: no cover - abstract
        raise NotImplementedError

    @property
    def output_name(self) -> str | None:
        """Name of the column this expression produces, if it has an obvious one."""
        return None

    # -- derived ----------------------------------------------------------------
    def columns(self) -> frozenset[str]:
        """Every input column the expression reads."""
        out: set[str] = set()
        stack: list[Expr] = [self]
        while stack:
            node = stack.pop()
            if isinstance(node, Col):
                out.add(node.name)
            stack.extend(node.children())
        return frozenset(out)

    @property
    def is_aggregate(self) -> bool:
        stack: list[Expr] = [self]
        while stack:
            node = stack.pop()
            if isinstance(node, Agg):
                return True
            stack.extend(node.children())
        return False

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.to_dict())

    def evaluate(self, row: Row) -> Any:
        """Value of the expression for one row (or a :class:`GroupRow`)."""
        return self.compiled()(row)

    def compiled(self) -> Fn:
        try:
            return self._fn
        except AttributeError:
            fn = self._build()
            object.__setattr__(self, "_fn", fn)
            return fn

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __bool__(self) -> bool:
        raise TypeError(
            "an expression has no truth value: combine predicates with &, | and ~ "
            "instead of and/or/not, and compare expressions only inside a plan"
        )

    def __repr__(self) -> str:
        return _render(self.to_dict())

    def same_as(self, other: Expr) -> bool:
        """Structural equality (``==`` builds a comparison expression instead)."""
        return self.to_dict() == other.to_dict()

    # -- naming ---------------------------------------------------------------
    def alias(self, name: str) -> Expr:
        return Alias(self, name)

    # -- operators ------------------------------------------------------------
    def __add__(self, other: Any) -> Expr:
        return BinOp("+", self, wrap(other))

    def __radd__(self, other: Any) -> Expr:
        return BinOp("+", wrap(other), self)

    def __sub__(self, other: Any) -> Expr:
        return BinOp("-", self, wrap(other))

    def __rsub__(self, other: Any) -> Expr:
        return BinOp("-", wrap(other), self)

    def __mul__(self, other: Any) -> Expr:
        return BinOp("*", self, wrap(other))

    def __rmul__(self, other: Any) -> Expr:
        return BinOp("*", wrap(other), self)

    def __truediv__(self, other: Any) -> Expr:
        return BinOp("/", self, wrap(other))

    def __rtruediv__(self, other: Any) -> Expr:
        return BinOp("/", wrap(other), self)

    def __floordiv__(self, other: Any) -> Expr:
        return BinOp("//", self, wrap(other))

    def __mod__(self, other: Any) -> Expr:
        return BinOp("%", self, wrap(other))

    def __pow__(self, other: Any) -> Expr:
        return BinOp("**", self, wrap(other))

    def __neg__(self) -> Expr:
        return Unary("neg", self)

    def __eq__(self, other: Any) -> Expr:  # type: ignore[override]
        return BinOp("==", self, wrap(other))

    def __ne__(self, other: Any) -> Expr:  # type: ignore[override]
        return BinOp("!=", self, wrap(other))

    def __lt__(self, other: Any) -> Expr:
        return BinOp("<", self, wrap(other))

    def __le__(self, other: Any) -> Expr:
        return BinOp("<=", self, wrap(other))

    def __gt__(self, other: Any) -> Expr:
        return BinOp(">", self, wrap(other))

    def __ge__(self, other: Any) -> Expr:
        return BinOp(">=", self, wrap(other))

    def __and__(self, other: Any) -> Expr:
        return BinOp("&", self, wrap(other))

    def __rand__(self, other: Any) -> Expr:
        return BinOp("&", wrap(other), self)

    def __or__(self, other: Any) -> Expr:
        return BinOp("|", self, wrap(other))

    def __ror__(self, other: Any) -> Expr:
        return BinOp("|", wrap(other), self)

    def __invert__(self) -> Expr:
        return Unary("not", self)

    __hash__ = None  # type: ignore[assignment]

    # -- row functions ------------------------------------------------------------
    def is_null(self) -> Expr:
        return Unary("is_null", self)

    def is_not_null(self) -> Expr:
        return Unary("is_not_null", self)

    def fill_null(self, value: Any) -> Expr:
        return Func("coalesce", (self, wrap(value)))

    def cast(self, dtype: str) -> Expr:
        if dtype not in _CASTS:
            raise ExpressionError(f"cannot cast to {dtype!r}; use one of {sorted(_CASTS)}")
        return Func("cast", (self,), (dtype,))

    def is_in(self, values: Iterable[Any]) -> Expr:
        return Func("is_in", (self,), (tuple(values),))

    def between(self, low: Any, high: Any) -> Expr:
        """Inclusive range test."""
        return BinOp("&", BinOp(">=", self, wrap(low)), BinOp("<=", self, wrap(high)))

    def abs(self) -> Expr:
        return Func("abs", (self,))

    def round(self, ndigits: int = 0) -> Expr:
        return Func("round", (self,), (int(ndigits),))

    def sqrt(self) -> Expr:
        return Func("sqrt", (self,))

    def log(self) -> Expr:
        return Func("log", (self,))

    def lower(self) -> Expr:
        return Func("lower", (self,))

    def upper(self) -> Expr:
        return Func("upper", (self,))

    def strip(self) -> Expr:
        return Func("strip", (self,))

    def str_len(self) -> Expr:
        return Func("str_len", (self,))

    def contains(self, substring: str) -> Expr:
        return Func("contains", (self,), (str(substring),))

    def startswith(self, prefix: str) -> Expr:
        return Func("startswith", (self,), (str(prefix),))

    def endswith(self, suffix: str) -> Expr:
        return Func("endswith", (self,), (str(suffix),))

    def year(self) -> Expr:
        return Func("year", (self,))

    def month(self) -> Expr:
        return Func("month", (self,))

    def day(self) -> Expr:
        return Func("day", (self,))

    # -- aggregations -------------------------------------------------------------
    def sum(self) -> Expr:
        return Agg("sum", self)

    def mean(self) -> Expr:
        return Agg("mean", self)

    def min(self) -> Expr:
        return Agg("min", self)

    def max(self) -> Expr:
        return Agg("max", self)

    def count(self) -> Expr:
        """Number of non-null values."""
        return Agg("count", self)

    def n_unique(self) -> Expr:
        """Number of distinct non-null values."""
        return Agg("n_unique", self)

    def std(self) -> Expr:
        return Agg("std", self)

    def var(self) -> Expr:
        return Agg("var", self)

    def median(self) -> Expr:
        return Agg("median", self)

    def quantile(self, q: float) -> Expr:
        if not 0 <= q <= 1:
            raise ExpressionError("quantile must be within [0, 1]")
        return Agg("quantile", self, (float(q),))

    def first(self) -> Expr:
        """First non-null value in row order."""
        return Agg("first", self)

    def last(self) -> Expr:
        """Last non-null value in row order."""
        return Agg("last", self)


def wrap(value: Any) -> Expr:
    """``value`` as an expression (literals become :class:`Lit`)."""
    return value if isinstance(value, Expr) else Lit(value)


def _init(obj: Expr, **fields: Any) -> None:
    for key, value in fields.items():
        object.__setattr__(obj, key, value)


# --------------------------------------------------------------------------- #
# Leaves
# --------------------------------------------------------------------------- #
class Col(Expr):
    __slots__ = ("name",)
    name: str

    def __init__(self, name: str) -> None:
        if not isinstance(name, str) or not name:
            raise ExpressionError(f"column name must be a non-empty string, got {name!r}")
        _init(self, name=name)

    @property
    def output_name(self) -> str:
        return self.name

    def to_dict(self) -> dict[str, Any]:
        return {"col": self.name}

    def _build(self) -> Fn:
        name = self.name
        return lambda row: row.get(name)


class Lit(Expr):
    __slots__ = ("value",)
    value: Any

    def __init__(self, value: Any) -> None:
        if isinstance(value, Expr):
            raise ExpressionError("Lit wraps plain values, not expressions")
        normalize(value)  # fail early on values that cannot be hashed / serialized
        _init(self, value=value)

    def to_dict(self) -> dict[str, Any]:
        return {"lit": normalize(self.value)}

    def _build(self) -> Fn:
        value = self.value
        return lambda row: value


def col(name: str) -> Col:
    """Reference a column."""
    return Col(name)


def lit(value: Any) -> Lit:
    """A literal value."""
    return Lit(value)


# --------------------------------------------------------------------------- #
# Operators
# --------------------------------------------------------------------------- #
def _arith(op: str) -> Callable[[Any, Any], Any]:
    def checked(fn: Callable[[Any, Any], Any]) -> Callable[[Any, Any], Any]:
        def run(a: Any, b: Any) -> Any:
            if a is None or b is None:
                return None
            if isinstance(a, bool) or isinstance(b, bool):
                raise ExpressionError(f"arithmetic {op!r} on a boolean ({a!r} {op} {b!r})")
            try:
                return fn(a, b)
            except ZeroDivisionError:
                return None
            except (TypeError, OverflowError, ArithmeticError) as exc:
                raise ExpressionError(f"cannot compute {a!r} {op} {b!r}: {exc}") from exc

        return run

    table: dict[str, Callable[[Any, Any], Any]] = {
        "+": lambda a, b: a + b,
        "-": lambda a, b: a - b,
        "*": lambda a, b: a * b,
        "/": lambda a, b: a / b,
        "//": lambda a, b: a // b,
        "%": lambda a, b: a % b,
        "**": lambda a, b: a**b,
    }
    return checked(table[op])


def _compare(op: str) -> Callable[[Any, Any], Any]:
    table: dict[str, Callable[[Any, Any], bool]] = {
        "==": lambda a, b: bool(a == b),
        "!=": lambda a, b: bool(a != b),
        "<": lambda a, b: bool(a < b),
        "<=": lambda a, b: bool(a <= b),
        ">": lambda a, b: bool(a > b),
        ">=": lambda a, b: bool(a >= b),
    }
    fn = table[op]

    def run(a: Any, b: Any) -> Any:
        if a is None or b is None:
            return None
        try:
            return fn(a, b)
        except TypeError as exc:
            raise ExpressionError(f"cannot compare {a!r} {op} {b!r}") from exc

    return run


def _as_bool(value: Any, op: str) -> bool | None:
    if value is None or isinstance(value, bool):
        return value
    raise ExpressionError(f"{op!r} needs booleans, got {value!r}")


def _and(a: Any, b: Any) -> Any:
    a, b = _as_bool(a, "&"), _as_bool(b, "&")
    if a is False or b is False:
        return False
    if a is None or b is None:
        return None
    return True


def _or(a: Any, b: Any) -> Any:
    a, b = _as_bool(a, "|"), _as_bool(b, "|")
    if a is True or b is True:
        return True
    if a is None or b is None:
        return None
    return False


_BINARY: dict[str, Callable[[Any, Any], Any]] = {
    **{op: _arith(op) for op in ("+", "-", "*", "/", "//", "%", "**")},
    **{op: _compare(op) for op in ("==", "!=", "<", "<=", ">", ">=")},
    "&": _and,
    "|": _or,
}


class BinOp(Expr):
    __slots__ = ("left", "op", "right")
    op: str
    left: Expr
    right: Expr

    def __init__(self, op: str, left: Expr, right: Expr) -> None:
        if op not in _BINARY:
            raise ExpressionError(f"unknown operator {op!r}")
        _init(self, op=op, left=left, right=right)

    def children(self) -> tuple[Expr, ...]:
        return (self.left, self.right)

    @property
    def output_name(self) -> str | None:
        return self.left.output_name

    def to_dict(self) -> dict[str, Any]:
        return {"op": self.op, "args": [self.left.to_dict(), self.right.to_dict()]}

    def _build(self) -> Fn:
        fn, left, right = _BINARY[self.op], self.left.compiled(), self.right.compiled()
        if self.op == "&":  # short-circuit: the right side is skipped when the left is False

            def run_and(row: Row) -> Any:
                a = left(row)
                return False if a is False else fn(a, right(row))

            return run_and
        if self.op == "|":

            def run_or(row: Row) -> Any:
                a = left(row)
                return True if a is True else fn(a, right(row))

            return run_or
        return lambda row: fn(left(row), right(row))


def _neg(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, bool):
        raise ExpressionError("cannot negate a boolean; use ~")
    try:
        return -v
    except TypeError as exc:
        raise ExpressionError(f"cannot negate {v!r}") from exc


def _not(v: Any) -> Any:
    v = _as_bool(v, "~")
    return None if v is None else not v


_UNARY: dict[str, Callable[[Any], Any]] = {
    "neg": _neg,
    "not": _not,
    "is_null": lambda v: v is None,
    "is_not_null": lambda v: v is not None,
}


class Unary(Expr):
    __slots__ = ("op", "operand")
    op: str
    operand: Expr

    def __init__(self, op: str, operand: Expr) -> None:
        if op not in _UNARY:
            raise ExpressionError(f"unknown unary operator {op!r}")
        _init(self, op=op, operand=operand)

    def children(self) -> tuple[Expr, ...]:
        return (self.operand,)

    @property
    def output_name(self) -> str | None:
        return self.operand.output_name

    def to_dict(self) -> dict[str, Any]:
        return {"op": self.op, "args": [self.operand.to_dict()]}

    def _build(self) -> Fn:
        fn, operand = _UNARY[self.op], self.operand.compiled()
        return lambda row: fn(operand(row))


# --------------------------------------------------------------------------- #
# Functions
# --------------------------------------------------------------------------- #
def _cast_int(v: Any) -> int:
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float):
        if not math.isfinite(v) or v != int(v):
            raise ValueError("not an integral value")
        return int(v)
    if isinstance(v, Decimal):
        if v != v.to_integral_value():
            raise ValueError("not an integral value")
        return int(v)
    if isinstance(v, str):
        return int(v.strip())
    if isinstance(v, int):
        return v
    raise TypeError(type(v).__name__)


def _cast_float(v: Any) -> float:
    if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool):
        return float(v)
    if isinstance(v, str):
        return float(v.strip())
    raise TypeError(type(v).__name__)


def _cast_bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, int) and v in (0, 1):
        return bool(v)
    if isinstance(v, str) and v.strip().lower() in ("true", "false", "1", "0"):
        return v.strip().lower() in ("true", "1")
    raise ValueError(f"{v!r} is not a boolean")


def _cast_str(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (_dt.date, _dt.datetime, _dt.time)):
        return v.isoformat()
    return str(v)


def _cast_date(v: Any) -> _dt.date:
    if isinstance(v, _dt.datetime):
        return v.date()
    if isinstance(v, _dt.date):
        return v
    if isinstance(v, str):
        return _dt.date.fromisoformat(v.strip()[:10])
    raise TypeError(type(v).__name__)


_CASTS: dict[str, Callable[[Any], Any]] = {
    "int64": _cast_int,
    "float64": _cast_float,
    "bool": _cast_bool,
    "string": _cast_str,
    "date": _cast_date,
}


def _null_safe(fn: Callable[..., Any], name: str) -> Callable[..., Any]:
    def run(value: Any, *params: Any) -> Any:
        if value is None:
            return None
        try:
            return fn(value, *params)
        except (TypeError, ValueError, AttributeError, ArithmeticError) as exc:
            raise ExpressionError(f"{name}({value!r}) failed: {exc}") from exc

    return run


def _cast(value: Any, dtype: str) -> Any:
    return _CASTS[dtype](value)


def _sqrt(v: Any) -> Any:
    return None if v < 0 else math.sqrt(v)


def _log(v: Any) -> Any:
    return None if v <= 0 else math.log(v)


def _date_part(part: str) -> Callable[[Any], int]:
    def run(v: Any) -> int:
        if isinstance(v, str):
            v = _dt.date.fromisoformat(v[:10])
        return int(getattr(v, part))

    return run


_UNARY_FUNCS: dict[str, Callable[..., Any]] = {
    "cast": _cast,
    "abs": abs,
    "round": lambda v, n: round(v, n),
    "sqrt": _sqrt,
    "log": _log,
    "lower": lambda v: v.lower(),
    "upper": lambda v: v.upper(),
    "strip": lambda v: v.strip(),
    "str_len": lambda v: len(v),
    "contains": lambda v, s: s in v,
    "startswith": lambda v, s: v.startswith(s),
    "endswith": lambda v, s: v.endswith(s),
    "year": _date_part("year"),
    "month": _date_part("month"),
    "day": _date_part("day"),
}
_FUNCS = {*_UNARY_FUNCS, "coalesce", "is_in"}


class Func(Expr):
    __slots__ = ("args", "name", "params")
    name: str
    args: tuple[Expr, ...]
    params: tuple[Any, ...]

    def __init__(self, name: str, args: tuple[Expr, ...], params: tuple[Any, ...] = ()) -> None:
        if name not in _FUNCS:
            raise ExpressionError(f"unknown function {name!r}")
        if name in _UNARY_FUNCS and len(args) != 1:
            raise ExpressionError(f"{name} takes one expression")
        if name == "cast" and (len(params) != 1 or params[0] not in _CASTS):
            raise ExpressionError(f"cannot cast to {params!r}")
        if name == "coalesce" and not args:
            raise ExpressionError("coalesce needs at least one expression")
        normalize(list(params))
        _init(self, name=name, args=tuple(args), params=tuple(params))

    def children(self) -> tuple[Expr, ...]:
        return self.args

    @property
    def output_name(self) -> str | None:
        return self.args[0].output_name

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"fn": self.name, "args": [a.to_dict() for a in self.args]}
        if self.params:
            out["params"] = normalize(list(self.params))
        return out

    def _build(self) -> Fn:
        args = [a.compiled() for a in self.args]
        if self.name == "coalesce":

            def run_coalesce(row: Row) -> Any:
                for arg in args:
                    value = arg(row)
                    if value is not None:
                        return value
                return None

            return run_coalesce
        if self.name == "is_in":
            values = self.params[0]
            hashable = _hashable_set(values)
            arg = args[0]

            def run_is_in(row: Row) -> Any:
                value = arg(row)
                if value is None:
                    return None
                if hashable is not None:
                    try:
                        return _typed_key(value) in hashable
                    except TypeError:
                        pass
                return any(_same(value, v) for v in values)

            return run_is_in
        fn, params, arg = _null_safe(_UNARY_FUNCS[self.name], self.name), self.params, args[0]
        return lambda row: fn(arg(row), *params)


def _typed_key(value: Any) -> tuple[str, Any]:
    """Hash key under which ``1`` and ``1.0`` are equal but ``True`` and ``1`` are not."""
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float, Decimal)):
        return ("num", value)
    return (type(value).__name__, value)


def _hashable_set(values: Iterable[Any]) -> set[tuple[str, Any]] | None:
    try:
        return {_typed_key(v) for v in values}
    except TypeError:
        return None


def _same(a: Any, b: Any) -> bool:
    try:
        return _typed_key(a) == _typed_key(b)
    except TypeError:
        return bool(a == b)


def coalesce(*exprs: Any) -> Expr:
    """First non-null value among ``exprs``."""
    return Func("coalesce", tuple(wrap(e) for e in exprs))


# --------------------------------------------------------------------------- #
# Conditionals
# --------------------------------------------------------------------------- #
class Case(Expr):
    __slots__ = ("branches", "default")
    branches: tuple[tuple[Expr, Expr], ...]
    default: Expr

    def __init__(self, branches: Sequence[tuple[Expr, Expr]], default: Expr) -> None:
        if not branches:
            raise ExpressionError("a conditional needs at least one when/then")
        _init(self, branches=tuple(branches), default=default)

    def children(self) -> tuple[Expr, ...]:
        return (*(e for pair in self.branches for e in pair), self.default)

    @property
    def output_name(self) -> str | None:
        return self.branches[0][1].output_name

    def to_dict(self) -> dict[str, Any]:
        return {
            "case": [[c.to_dict(), v.to_dict()] for c, v in self.branches],
            "else": self.default.to_dict(),
        }

    def _build(self) -> Fn:
        branches = [(c.compiled(), v.compiled()) for c, v in self.branches]
        default = self.default.compiled()

        def run(row: Row) -> Any:
            for cond, value in branches:
                if _as_bool(cond(row), "when") is True:
                    return value(row)
            return default(row)

        return run


class When:
    """Builder: ``when(cond).then(a).when(cond2).then(b).otherwise(c)``."""

    def __init__(self, branches: tuple[tuple[Expr, Expr], ...], pending: Expr) -> None:
        self._branches = branches
        self._pending = pending

    def then(self, value: Any) -> Then:
        return Then((*self._branches, (self._pending, wrap(value))))


class Then:
    def __init__(self, branches: tuple[tuple[Expr, Expr], ...]) -> None:
        self._branches = branches

    def when(self, condition: Any) -> When:
        return When(self._branches, wrap(condition))

    def otherwise(self, value: Any) -> Expr:
        return Case(self._branches, wrap(value))

    def end(self) -> Expr:
        """Close the conditional with a null default."""
        return Case(self._branches, Lit(None))


def when(condition: Any) -> When:
    return When((), wrap(condition))


# --------------------------------------------------------------------------- #
# Naming
# --------------------------------------------------------------------------- #
class Alias(Expr):
    __slots__ = ("expr", "name")
    expr: Expr
    name: str

    def __init__(self, expr: Expr, name: str) -> None:
        if not isinstance(name, str) or not name:
            raise ExpressionError(f"alias must be a non-empty string, got {name!r}")
        _init(self, expr=expr, name=name)

    def children(self) -> tuple[Expr, ...]:
        return (self.expr,)

    @property
    def output_name(self) -> str:
        return self.name

    def to_dict(self) -> dict[str, Any]:
        return {"alias": self.name, "expr": self.expr.to_dict()}

    def _build(self) -> Fn:
        return self.expr.compiled()


# --------------------------------------------------------------------------- #
# Aggregations
# --------------------------------------------------------------------------- #
def _sum(values: list[Any]) -> Any:
    if not values:
        return 0
    if any(isinstance(v, bool) for v in values):
        raise ExpressionError("cannot sum booleans; cast them first")
    if any(isinstance(v, float) for v in values):
        return math.fsum(values)
    try:
        return sum(values)
    except TypeError as exc:
        raise ExpressionError(f"cannot sum {values[:3]!r}…") from exc


def _mean(values: list[Any]) -> Any:
    if not values:
        return None
    total = _sum(values)
    return float(total) / len(values) if not isinstance(total, Decimal) else total / len(values)


def _var(values: list[Any]) -> Any:
    if len(values) < 2:
        return None
    floats = [float(v) for v in values]
    mean = math.fsum(floats) / len(floats)
    return math.fsum((v - mean) ** 2 for v in floats) / (len(floats) - 1)


def _std(values: list[Any]) -> Any:
    variance = _var(values)
    return None if variance is None else math.sqrt(variance)


def _quantile(values: list[Any], q: float) -> Any:
    if not values:
        return None
    try:
        ordered = sorted(values)
    except TypeError as exc:
        raise ExpressionError("quantile needs comparable values") from exc
    pos = (len(ordered) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return ordered[int(pos)]
    return float(ordered[lo]) + (float(ordered[hi]) - float(ordered[lo])) * (pos - lo)


def _extreme(pick: Callable[[list[Any]], Any]) -> Callable[[list[Any]], Any]:
    def run(values: list[Any]) -> Any:
        if not values:
            return None
        try:
            return pick(values)
        except TypeError as exc:
            raise ExpressionError("min/max need comparable values") from exc

    return run


def _n_unique(values: list[Any]) -> int:
    try:
        return len({_typed_key(v) for v in values})
    except TypeError:
        return len({repr(normalize(v)) for v in values})


_AGGS: dict[str, Callable[..., Any]] = {
    "sum": _sum,
    "mean": _mean,
    "min": _extreme(min),
    "max": _extreme(max),
    "count": len,
    "n_unique": _n_unique,
    "std": _std,
    "var": _var,
    "median": lambda vs: _quantile(vs, 0.5),
    "quantile": _quantile,
    "first": lambda vs: vs[0] if vs else None,
    "last": lambda vs: vs[-1] if vs else None,
}
AGGREGATIONS = frozenset(_AGGS) | {"len"}


class Agg(Expr):
    """An aggregation over the rows of a group (nulls skipped)."""

    __slots__ = ("expr", "fn", "params")
    fn: str
    expr: Expr | None
    params: tuple[Any, ...]

    def __init__(self, fn: str, expr: Expr | None, params: tuple[Any, ...] = ()) -> None:
        if fn not in AGGREGATIONS:
            raise ExpressionError(f"unknown aggregation {fn!r}; use {sorted(AGGREGATIONS)}")
        if (fn == "len") != (expr is None):
            raise ExpressionError("only len() aggregates without an expression")
        if expr is not None and expr.is_aggregate:
            raise ExpressionError(f"nested aggregation in {fn}()")
        _init(self, fn=fn, expr=expr, params=tuple(params))

    def children(self) -> tuple[Expr, ...]:
        return () if self.expr is None else (self.expr,)

    @property
    def output_name(self) -> str | None:
        return "len" if self.expr is None else self.expr.output_name

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"agg": self.fn}
        if self.expr is not None:
            out["expr"] = self.expr.to_dict()
        if self.params:
            out["params"] = normalize(list(self.params))
        return out

    def _build(self) -> Fn:
        fn_name = self.fn
        if self.expr is None:

            def run_len(row: Row) -> Any:
                return len(_group_rows(row, fn_name))

            return run_len
        inner, agg, params = self.expr.compiled(), _AGGS[self.fn], self.params

        def run(row: Row) -> Any:
            values = [v for v in map(inner, _group_rows(row, fn_name)) if v is not None]
            return agg(values, *params)

        return run


def _group_rows(row: Row, fn: str) -> Sequence[Row]:
    if not isinstance(row, GroupRow):
        raise ExpressionError(f"aggregation {fn}() used outside of group_by/agg")
    return row.rows


def count_rows() -> Expr:
    """Number of rows in the group (nulls included)."""
    return Agg("len", None)


# --------------------------------------------------------------------------- #
# Serialization
# --------------------------------------------------------------------------- #
_MAX_DEPTH = 256


def expr_from_dict(data: Mapping[str, Any], *, _depth: int = 0) -> Expr:
    """Rebuild an expression from :meth:`Expr.to_dict` output (strict; no code execution)."""
    if _depth > _MAX_DEPTH:
        raise ExpressionError("expression nested too deeply")
    if not isinstance(data, Mapping):
        raise ExpressionError(f"expression must be an object, got {type(data).__name__}")

    def sub(item: Any) -> Expr:
        return expr_from_dict(item, _depth=_depth + 1)

    keys = set(data)

    def expect(*allowed: str) -> None:
        if not keys <= set(allowed):
            raise ExpressionError(f"unexpected keys {sorted(keys - set(allowed))} in expression")

    if "col" in data:
        expect("col")
        return Col(data["col"])
    if "lit" in data:
        expect("lit")
        return Lit(denormalize(data["lit"]))
    if "alias" in data:
        expect("alias", "expr")
        return Alias(sub(data["expr"]), data["alias"])
    if "case" in data:
        expect("case", "else")
        branches = [(sub(c), sub(v)) for c, v in data["case"]]
        return Case(branches, sub(data["else"]))
    if "agg" in data:
        expect("agg", "expr", "params")
        inner = sub(data["expr"]) if "expr" in data else None
        return Agg(data["agg"], inner, tuple(denormalize(data.get("params", []))))
    if "fn" in data:
        expect("fn", "args", "params")
        params = denormalize(data.get("params", []))
        if data["fn"] == "is_in":
            params = [tuple(params[0])]
        return Func(data["fn"], tuple(sub(a) for a in data.get("args", [])), tuple(params))
    if "op" in data:
        expect("op", "args")
        args = data.get("args", [])
        if data["op"] in _UNARY:
            if len(args) != 1:
                raise ExpressionError(f"{data['op']} takes one argument")
            return Unary(data["op"], sub(args[0]))
        if len(args) != 2:
            raise ExpressionError(f"{data['op']} takes two arguments")
        return BinOp(data["op"], sub(args[0]), sub(args[1]))
    raise ExpressionError(f"unrecognized expression {dict(data)!r}")


def _render(data: Mapping[str, Any]) -> str:
    if "col" in data:
        return f"col({data['col']!r})"
    if "lit" in data:
        return repr(denormalize(data["lit"]))
    if "alias" in data:
        return f"{_render(data['expr'])}.alias({data['alias']!r})"
    if "case" in data:
        parts = " ".join(f"when {_render(c)} then {_render(v)}" for c, v in data["case"])
        return f"(case {parts} else {_render(data['else'])})"
    if "agg" in data:
        inner = _render(data["expr"]) if "expr" in data else ""
        params = ", ".join(repr(p) for p in denormalize(data.get("params", [])))
        return f"{data['agg']}({inner}{', ' + params if params else ''})"
    if "fn" in data:
        args = [_render(a) for a in data["args"]] + [repr(p) for p in denormalize(data.get("params", []))]
        return f"{data['fn']}({', '.join(args)})"
    args = data["args"]
    if len(args) == 1:
        symbol = {"neg": "-", "not": "~"}.get(data["op"])
        return f"{symbol}{_render(args[0])}" if symbol else f"{_render(args[0])}.{data['op']}()"
    return f"({_render(args[0])} {data['op']} {_render(args[1])})"


def as_named(exprs: Iterable[Any], **named: Any) -> list[tuple[str, Expr]]:
    """Normalize ``select``/``with_columns``/``agg`` arguments into ``(name, expr)`` pairs."""
    out: list[tuple[str, Expr]] = []
    for item in exprs:
        expr = Col(item) if isinstance(item, str) else item
        if not isinstance(expr, Expr):
            raise ExpressionError(f"expected a column name or expression, got {item!r}")
        name = expr.output_name
        if name is None:
            raise ExpressionError(f"give {expr!r} a name with .alias(...)")
        out.append((name, expr))
    for name, item in named.items():
        out.append((name, wrap(item) if not isinstance(item, str) else Col(item)))
    names = [n for n, _ in out]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise ExpressionError(f"duplicate output columns {dupes}")
    return out


__all__ = [
    "AGGREGATIONS",
    "Agg",
    "Alias",
    "BinOp",
    "Case",
    "Col",
    "Expr",
    "Func",
    "GroupRow",
    "Lit",
    "Unary",
    "as_named",
    "coalesce",
    "col",
    "count_rows",
    "expr_from_dict",
    "lit",
    "when",
    "wrap",
]
