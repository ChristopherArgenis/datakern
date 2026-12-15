"""Seeded fuzzing of the data boundary (spec section 6: intentional corruption, contract violations).

* Thousands of randomly corrupted rows: the validator never crashes, flags
  every corrupted row and nothing else.
* Canonical serialization round-trips random nested values exactly (which
  makes hashing injective: two different values never share a hash input).
* Rejected ingestions leave the repository byte-for-byte untouched and do
  not leak memory.
"""

from __future__ import annotations

import datetime as dt
import gc
import hashlib
import json
import math
import random
import tracemalloc
from pathlib import Path
from typing import Any

import pytest

from datakern import (
    ContractViolationError,
    DataEngineerWorkspace,
    Principal,
    Role,
    build_manifest,
    validate,
)
from datakern._canonical import canonical_json, denormalize

pytestmark = pytest.mark.adversary

SEEDS = range(40)
ROWS_PER_SEED = 60


def _clean_row(i: int, rng: random.Random) -> dict[str, Any]:
    return {"user_id": f"u{i}", "session_count": rng.randint(0, 500), "churn_probability": rng.random()}


CORRUPTIONS = {
    "nan": lambda r, rng: r.__setitem__("churn_probability", math.nan),
    "inf": lambda r, rng: r.__setitem__("churn_probability", rng.choice([math.inf, -math.inf])),
    "out_of_range": lambda r, rng: r.__setitem__("churn_probability", rng.choice([1.5, -0.2, 1e30])),
    "negative_count": lambda r, rng: r.__setitem__("session_count", -rng.randint(1, 10)),
    "int32_overflow": lambda r, rng: r.__setitem__("session_count", 2**31 + rng.randint(0, 10)),
    "fractional_int": lambda r, rng: r.__setitem__("session_count", 3.5),
    "bool_as_int": lambda r, rng: r.__setitem__("session_count", True),
    "string_number": lambda r, rng: r.__setitem__("churn_probability", "0.5"),
    "container": lambda r, rng: r.__setitem__("session_count", rng.choice([[1], {"v": 1}, (1,)])),
    "null": lambda r, rng: r.__setitem__(rng.choice(["user_id", "session_count", "churn_probability"]), None),
    "missing_key": lambda r, rng: r.pop(rng.choice(["user_id", "session_count", "churn_probability"])),
    "extra_key": lambda r, rng: r.__setitem__(rng.choice(["evil", "__class__", "$ref", ""]), "x"),
    "lone_surrogate": lambda r, rng: r.__setitem__("user_id", "u\ud800"),
    "raw_bytes": lambda r, rng: r.__setitem__("user_id", b"\xff\xfe"),
}


def _fuzz_rows(seed: int) -> tuple[list[dict[str, Any]], set[int], set[int]]:
    """Rows, indexes of rows corrupted in place, and the rows of an injected duplicate key."""
    rng = random.Random(seed)
    rows, corrupted, duplicates = [], set(), set()
    for i in range(ROWS_PER_SEED):
        row = _clean_row(i, rng)
        if rng.random() < 0.3:
            CORRUPTIONS[rng.choice(sorted(CORRUPTIONS))](row, rng)
            corrupted.add(i)
        rows.append(row)
    if rng.random() < 0.5:  # duplicate primary key: the later row is the offender
        src, dst = rng.sample(range(ROWS_PER_SEED), 2)
        if not {src, dst} & corrupted:
            rows[dst]["user_id"] = rows[src]["user_id"]
            duplicates = {src, dst}
    return rows, corrupted, duplicates


@pytest.mark.parametrize("seed", SEEDS)
def test_validator_flags_exactly_the_corrupted_rows(contract, seed):
    rows, corrupted, duplicates = _fuzz_rows(seed)
    report = validate(rows, contract, max_violations=100_000)  # must never raise
    flagged = {v.row for v in report.violations if v.row is not None}
    assert corrupted <= flagged, f"missed corrupted rows {sorted(corrupted - flagged)}"
    if duplicates:
        assert flagged & duplicates, "duplicate primary key not detected"
    assert flagged <= corrupted | _duplicate_partners(rows), "clean rows were flagged"
    assert report.ok is not bool(corrupted or duplicates)
    if corrupted or duplicates:
        with pytest.raises(ContractViolationError):
            build_manifest(rows, contract)
    else:
        build_manifest(rows, contract).verify(rows)


def _duplicate_partners(rows: list[dict[str, Any]]) -> set[int]:
    seen: dict[Any, list[int]] = {}
    for i, r in enumerate(rows):
        key = r.get("user_id")
        if isinstance(key, str):
            seen.setdefault(key, []).append(i)
    return {i for idx in seen.values() if len(idx) > 1 for i in idx}


# --------------------------------------------------------------------------- #
# Canonical serialization
# --------------------------------------------------------------------------- #
def _random_value(rng: random.Random, depth: int = 0) -> Any:
    kinds = ["int", "float", "special", "str", "dollar", "bool", "none", "datetime", "date"]
    if depth < 3:
        kinds += ["list", "dict", "dict"]
    kind = rng.choice(kinds)
    if kind == "int":
        return rng.choice([0, 1, -1, 2**53 + 1, -(2**63), rng.randint(-(10**6), 10**6)])
    if kind == "float":
        return rng.choice([0.1, -2.5, 1e-310, 1.0, rng.uniform(-1e6, 1e6)])
    if kind == "special":
        return rng.choice([math.nan, math.inf, -math.inf, -0.0])
    if kind == "str":
        return rng.choice(["", "a", "ñ", "日本", "\x00", "line\nbreak", '"quoted"', "1", "true", "null"])
    if kind == "dollar":
        return rng.choice(["$float", "$$", "$datetime", "$x"])
    if kind == "bool":
        return rng.choice([True, False])
    if kind == "none":
        return None
    if kind == "datetime":
        return dt.datetime(2026, 1, 1, rng.randint(0, 23), tzinfo=dt.timezone.utc)
    if kind == "date":
        return dt.date(2026, rng.randint(1, 12), 1)
    if kind == "list":
        return [_random_value(rng, depth + 1) for _ in range(rng.randint(0, 4))]
    keys = ["a", "b", "$float", "$$x", "$datetime", "", "ñ"]
    return {rng.choice(keys): _random_value(rng, depth + 1) for _ in range(rng.randint(0, 4))}


def _strict_equal(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return (math.isnan(a) and math.isnan(b)) or (a == b and math.copysign(1, a) == math.copysign(1, b))
    if isinstance(a, list):
        return len(a) == len(b) and all(_strict_equal(x, y) for x, y in zip(a, b, strict=True))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_strict_equal(a[k], b[k]) for k in a)
    return bool(a == b)


def test_canonical_serialization_round_trips_random_values():
    rng = random.Random(2026)
    digests: dict[str, Any] = {}
    for _ in range(20_000):
        value = _random_value(rng)
        text = canonical_json(value)
        restored = denormalize(json.loads(text))
        assert _strict_equal(restored, value), (value, restored)
        digest = hashlib.sha256(text.encode()).hexdigest()
        if digest in digests:  # equal digests only for strictly equal values
            assert _strict_equal(digests[digest], value)
        digests[digest] = value


# --------------------------------------------------------------------------- #
# Rejections leave no trace and leak nothing
# --------------------------------------------------------------------------- #
def _state(root: Path) -> dict[str, bytes]:
    base = root / ".datakern"
    return {
        str(p.relative_to(base)): p.read_bytes()
        for p in sorted(base.rglob("*"))
        if p.is_file() and p.name != "audit.log"
    }


def test_rejected_ingestions_leave_state_untouched_and_do_not_leak(repo, contract, rows):
    engineer = DataEngineerWorkspace(repo, Principal("ada", [Role.DATA_ENGINEER]), audit=False)
    engineer.ingest("users", rows, contract)
    before = _state(repo.root)
    bad_batches = [
        [dict(r, injected="DROP TABLE") for r in rows],
        [{k: v for k, v in r.items() if k != "user_id"} for r in rows],
        [dict(r, session_count=str(r["session_count"])) for r in rows],
        [dict(r, churn_probability=math.nan) for r in rows],
        [*rows, dict(rows[0])],
    ]

    def attempt(n: int) -> None:
        for i in range(n):
            with pytest.raises(ContractViolationError):
                engineer.ingest("users", bad_batches[i % len(bad_batches)], contract)

    attempt(50)  # warm caches
    gc.collect()
    tracemalloc.start()
    baseline = tracemalloc.take_snapshot()
    attempt(500)
    gc.collect()
    growth = sum(s.size_diff for s in tracemalloc.take_snapshot().compare_to(baseline, "filename"))
    tracemalloc.stop()
    assert growth < 512 * 1024, f"memory grew by {growth} bytes over 500 rejected ingestions"
    assert _state(repo.root) == before  # no new objects, refs, index entries or runs
