"""Tampered checkpoint stores must never execute code nor feed forged results."""

from __future__ import annotations

import hashlib
import json
import pickle
import zlib

import pytest

from datakern import DAG, Engine
from datakern.core import LocalCheckpointStore

pytestmark = pytest.mark.adversary

EXECUTED: list[str] = []


class Exploit:
    def __reduce__(self):
        return (EXECUTED.append, ("pwned",))


def _forge(
    store: LocalCheckpointStore, key: str, node: str, codec: str, payload: bytes, output_hash: str
) -> None:
    header = {
        "key": key,
        "node": node,
        "codec": codec,
        "output_hash": output_hash,
        "payload_sha256": hashlib.sha256(payload).hexdigest(),
    }
    path = store._path(key)
    path.write_bytes(zlib.compress(json.dumps(header).encode() + b"\0" + payload))


def _dag() -> DAG:
    dag = DAG()
    dag.add("rows", lambda: [{"v": 1}])
    return dag


def test_pickle_payload_injected_into_json_node_is_not_loaded(tmp_path):
    engine = Engine.local(tmp_path)
    first = engine.run(_dag())
    key = first.record.nodes["rows"].key
    payload = pickle.dumps(Exploit())
    _forge(engine.checkpoints, key, "rows", "pickle", payload, hashlib.sha256(payload).hexdigest())

    result = Engine.local(tmp_path).run(_dag())
    assert EXECUTED == []
    assert result["rows"] == [{"v": 1}]
    assert result.computed == ["rows"]


def test_forged_json_result_with_stale_output_hash_is_rejected(tmp_path):
    engine = Engine.local(tmp_path)
    first = engine.run(_dag())
    run = first.record.nodes["rows"]
    forged = b'[{"v":999}]'
    _forge(engine.checkpoints, run.key, "rows", "json", forged, run.output_hash)

    result = Engine.local(tmp_path).run(_dag())
    assert result["rows"] == [{"v": 1}]
    assert result.computed == ["rows"]
