from __future__ import annotations

import datetime as dt
import json
import math
from decimal import Decimal

import pytest

from datakern import (
    Contract,
    ContractDefinitionError,
    ContractViolationError,
    DataType,
    Field,
    Manifest,
    ManifestIntegrityError,
    Schema,
    build_manifest,
    enforce,
    validate,
    validate_io,
)
from datakern._canonical import canonical_json, dataset_digest, decode_records, encode_records


# --------------------------------------------------------------------------- #
# Definitions
# --------------------------------------------------------------------------- #
def test_reference_contract_loads(contract):
    assert contract.contract_id == "cnt_features_user_retention"
    assert contract.version == "1.2.0"
    assert contract.dataset_name == "user_retention_metrics"
    assert contract.schema.names == ["user_id", "session_count", "churn_probability"]
    assert contract.schema.field("session_count").type is DataType.INT32


def test_contract_roundtrip_and_fingerprint_stability(contract):
    again = Contract.from_json(contract.to_json())
    assert again == contract
    assert again.fingerprint == contract.fingerprint
    assert len(contract.fingerprint) == 64


def test_fingerprint_changes_with_definition(contract):
    evolved = contract.evolve("1.3.0")
    assert evolved.fingerprint != contract.fingerprint
    with pytest.raises(ContractDefinitionError):
        contract.evolve("1.2.0")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": "bad name", "type": "string"},
        {"name": "x", "type": "varchar"},
        {"name": "x", "type": "string", "min": 0},
        {"name": "x", "type": "int32", "min": 5, "max": 1},
        {"name": "x", "type": "int32", "pattern": "a+"},
        {"name": "x", "type": "string", "pattern": "("},
        {"name": "x", "type": "int64", "allow_nan": True},
        {"name": "x", "type": "string", "nullable": "yes"},
    ],
)
def test_invalid_field_definitions(kwargs):
    with pytest.raises(ContractDefinitionError):
        Field(**kwargs)


def test_invalid_contracts():
    schema = Schema((Field("a", "string"),))
    with pytest.raises(ContractDefinitionError):
        Contract("ok", "1.0", schema)  # not semver
    with pytest.raises(ContractDefinitionError):
        Contract("1bad", "1.0.0", schema)
    with pytest.raises(ContractDefinitionError):
        Schema((Field("a", "string"), Field("a", "int32")))
    with pytest.raises(ContractDefinitionError):
        Contract.from_dict({"contract_id": "c", "version": "1.0.0", "schema": {"fields": []}, "evil": 1})
    with pytest.raises(ContractDefinitionError):
        Contract.from_json("{not json")


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #
def test_valid_rows_pass(contract, rows):
    report = validate(rows, contract)
    assert report.ok, report.summary()
    assert report.row_count == 3


def test_columnar_input_is_accepted(contract, rows):
    columns = {k: [r[k] for r in rows] for k in rows[0]}
    assert validate(columns, contract).ok


def _codes(report):
    return sorted({v.code for v in report.violations})


@pytest.mark.parametrize(
    ("row", "code"),
    [
        ({"user_id": None, "session_count": 1, "churn_probability": 0.5}, "null_value"),
        ({"user_id": 7, "session_count": 1, "churn_probability": 0.5}, "type_mismatch"),
        ({"user_id": "x", "session_count": True, "churn_probability": 0.5}, "type_mismatch"),
        ({"user_id": "x", "session_count": 1.0, "churn_probability": 0.5}, "type_mismatch"),
        ({"user_id": "x", "session_count": 2**31, "churn_probability": 0.5}, "out_of_type_range"),
        ({"user_id": "x", "session_count": -1, "churn_probability": 0.5}, "below_min"),
        ({"user_id": "x", "session_count": 1, "churn_probability": 1.5}, "above_max"),
        ({"user_id": "x", "session_count": 1, "churn_probability": math.nan}, "nan_value"),
        ({"user_id": "x", "session_count": 1, "churn_probability": 1e39}, "out_of_type_range"),
        ({"user_id": "x", "session_count": 1}, "missing_field"),
        ({"user_id": "x", "session_count": 1, "churn_probability": 0.5, "extra": 1}, "unexpected_field"),
    ],
)
def test_violations(contract, row, code):
    report = validate([row], contract)
    assert not report.ok
    assert code in _codes(report), report.summary()


def test_unique_detects_duplicates(contract, rows):
    rows.append(dict(rows[0]))
    report = validate(rows, contract)
    assert _codes(report) == ["duplicate_value"]
    assert report.violations[0].row == 3


def test_non_strict_schema_allows_extra_and_missing_nullable():
    schema = Schema((Field("a", "int64"), Field("b", "string", nullable=True)), strict_mode=False)
    assert validate([{"a": 1, "zzz": 2}], schema).ok
    assert not validate([{"b": "x"}], schema).ok  # a is required


def test_allowed_values_pattern_and_temporal_types():
    schema = Schema(
        (
            Field("tier", "string", allowed_values=["free", "pro"]),
            Field("email", "string", pattern=r"[^@]+@[^@]+"),
            Field("day", "date", min=dt.date(2024, 1, 1)),
            Field("at", "timestamp"),
            Field("price", "decimal", min=Decimal("0")),
        )
    )
    good = {
        "tier": "pro",
        "email": "a@b.c",
        "day": dt.date(2025, 1, 1),
        "at": dt.datetime(2025, 1, 1, 10),
        "price": Decimal("9.99"),
    }
    assert validate([good], schema).ok
    bad = {
        "tier": "gold",
        "email": "nope",
        "day": dt.datetime(2025, 1, 1),
        "at": "2025-01-01",
        "price": Decimal("-1"),
    }
    assert _codes(validate([bad], schema)) == [
        "below_min",
        "pattern_mismatch",
        "type_mismatch",
        "value_not_allowed",
    ]


def test_report_truncation():
    schema = Schema((Field("a", "int8"),))
    report = validate([{"a": "x"}] * 50, schema, max_violations=5)
    assert report.violation_count == 50
    assert len(report.violations) == 5
    assert report.truncated
    assert "and 45 more" in report.summary(limit=5)


def test_invalid_container_is_a_violation_not_a_crash(contract):
    report = validate("not a table", contract)
    assert _codes(report) == ["invalid_input"]
    with pytest.raises(ContractViolationError):
        enforce(42, contract)


def test_enforce_and_validate_io(contract, rows):
    assert enforce(rows, contract) == rows

    @validate_io(input=contract, output=contract)
    def passthrough(data):
        return data

    assert passthrough(rows) == rows

    @validate_io(output=contract)
    def broken(data):
        return [{"user_id": "x"}]

    with pytest.raises(ContractViolationError) as info:
        broken(rows)
    assert info.value.report is not None
    assert not info.value.report.ok


# --------------------------------------------------------------------------- #
# Canonical encoding & manifests
# --------------------------------------------------------------------------- #
def test_canonical_encoding_is_order_independent_and_injective():
    assert canonical_json({"b": 1, "a": 2}) == canonical_json({"a": 2, "b": 1})
    assert canonical_json({"$float": "nan"}) != canonical_json(math.nan)
    assert canonical_json(1) != canonical_json(1.0)


def test_records_roundtrip_exotic_values():
    rows = [
        {
            "f": math.inf,
            "n": math.nan,
            "d": dt.date(2025, 1, 2),
            "t": dt.datetime(2025, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc),
            "m": Decimal("1.10"),
            "b": b"\x00\xff",
            "$tricky": {"$float": "inf"},
        }
    ]
    back = decode_records(encode_records(rows))[0]
    assert back["f"] == math.inf and math.isnan(back["n"])
    assert back["d"] == rows[0]["d"] and back["t"] == rows[0]["t"]
    assert back["m"] == Decimal("1.10") and back["b"] == b"\x00\xff"
    assert back["$tricky"] == {"$float": "inf"}


def test_manifest_matches_spec_shape(contract, rows):
    m = build_manifest(rows, contract, upstream_sources=["raw_events_stream", "crm_user_dim"])
    d = m.to_dict()
    assert d["$schema"] == "https://specs.datakern.org/v1/contract.json"
    assert d["dataset"]["name"] == "user_retention_metrics"
    assert d["dataset"]["row_count"] == 3
    assert d["dataset"]["hash_sha256"] == dataset_digest(rows)[0]
    assert d["lineage"]["upstream_sources"] == ["raw_events_stream", "crm_user_dim"]
    assert d["lineage"]["execution_id"].startswith("run_")
    assert d["lineage"]["timestamp_utc"].endswith("Z")
    assert d["manifest_sha256"] == m.digest
    m.verify(rows)


def test_manifest_is_deterministic_given_lineage(contract, rows):
    kw = {"execution_id": "run_1", "timestamp_utc": "2025-01-15T10:00:00Z", "include_environment": False}
    assert build_manifest(rows, contract, **kw).digest == build_manifest(list(rows), contract, **kw).digest


def test_manifest_rejects_invalid_data(contract):
    with pytest.raises(ContractViolationError):
        build_manifest([{"user_id": None}], contract)


def test_manifest_roundtrip_and_tamper_detection(tmp_path, contract, rows):
    m = build_manifest(rows, contract)
    path = m.save(tmp_path / "manifest.json")
    assert Manifest.load(path) == m

    tampered = json.loads(path.read_text())
    tampered["dataset"]["row_count"] = 999
    path.write_text(json.dumps(tampered))
    with pytest.raises(ManifestIntegrityError):
        Manifest.load(path)

    with pytest.raises(ManifestIntegrityError):
        m.verify(rows[:-1])
    altered = [dict(r) for r in rows]
    altered[0]["churn_probability"] = 0.11
    with pytest.raises(ManifestIntegrityError):
        m.verify(altered)


def test_manifest_can_be_read_back_as_contract(contract, rows):
    m = build_manifest(rows, contract)
    assert Contract.from_dict(m.to_dict()).schema == contract.schema
    rebuilt = m.contract()
    assert (rebuilt.contract_id, rebuilt.version, rebuilt.schema) == (
        contract.contract_id,
        contract.version,
        contract.schema,
    )
