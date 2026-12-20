"""Adversarial vectors against contracts and manifests (spec section 6)."""

from __future__ import annotations

import json
import math
import random

import pytest

from datakern import (
    Contract,
    ContractViolationError,
    Manifest,
    ManifestIntegrityError,
    build_manifest,
    validate,
)
from datakern._canonical import canonical_bytes, canonical_json
from datakern.core.exceptions import ContractDefinitionError, SerializationError

pytestmark = pytest.mark.adversary


def test_numeric_noise_injection_is_caught(contract, rows):
    rng = random.Random(1234)
    poisons = [math.nan, math.inf, -math.inf, 1e40, -1e-320, "0.5", None, True, [0.5], {"v": 0.5}]
    noisy = []
    for i in range(200):
        row = dict(rows[i % 3], user_id=f"u{i}")
        if i % 4 == 0:
            row["churn_probability"] = rng.choice(poisons)
        noisy.append(row)
    report = validate(noisy, contract, max_violations=10_000)
    poisoned_rows = {i for i in range(200) if i % 4 == 0 and noisy[i]["churn_probability"] != -1e-320}
    flagged = {v.row for v in report.violations}
    assert poisoned_rows <= flagged


def test_malicious_strings_are_rejected(contract):
    rows = [
        {"user_id": "\ud800", "session_count": 1, "churn_probability": 0.1},  # lone surrogate
        {"user_id": b"\xff\xfe", "session_count": 2, "churn_probability": 0.1},  # raw bytes
    ]
    report = validate(rows, contract)
    assert {v.code for v in report.violations} == {"invalid_utf8", "type_mismatch"}
    with pytest.raises(SerializationError):
        canonical_bytes({"k": "\udfff"})


def test_misaligned_schemas_are_rejected(contract, rows):
    variants = [
        [{k: v for k, v in r.items() if k != "user_id"} for r in rows],  # primary key omitted
        [dict(r, injected="DROP TABLE") for r in rows],  # foreign field
        [dict(r, session_count=str(r["session_count"])) for r in rows],  # incompatible type
        [[r["user_id"], r["session_count"]] for r in rows],  # not even mappings
        {"user_id": ["a", "b"], "session_count": [1]},  # ragged columns
    ]
    for data in variants:
        assert not validate(data, contract).ok
        with pytest.raises(ContractViolationError):
            build_manifest(data, contract)


def test_tag_collision_cannot_forge_hashes():
    # A user dict shaped like an internal tag must not hash like the tagged value.
    assert canonical_json([{"$float": "nan"}]) != canonical_json([math.nan])
    assert canonical_json({"$$x": 1}) != canonical_json({"$x": 1})


def test_manifest_field_tampering_matrix(contract, rows):
    original = build_manifest(rows, contract).to_dict()
    tamper_paths = [
        ("dataset", "hash_sha256"),
        ("dataset", "row_count"),
        ("lineage", "upstream_sources"),
        ("lineage", "execution_id"),
        ("schema", "strict_mode"),
        ("version",),
    ]
    for path in tamper_paths:
        doc = json.loads(json.dumps(original))
        target = doc
        for key in path[:-1]:
            target = target[key]
        value = target[path[-1]]
        target[path[-1]] = (
            not value
            if isinstance(value, bool)
            else value + 1
            if isinstance(value, int)
            else [*value, "evil"]
            if isinstance(value, list)
            else "9.9.9"
            if path == ("version",)
            else "0" * 64
        )
        with pytest.raises(ManifestIntegrityError):
            Manifest.from_dict(doc)


def test_contract_injection_via_unknown_keys_is_refused(contract):
    doc = contract.to_dict()
    doc["schema"]["fields"][0]["__class__"] = "os.system"
    with pytest.raises(ContractDefinitionError):
        Contract.from_dict(doc)
