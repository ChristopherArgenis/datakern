"""Adversarial checks for Layer 3: corrupted packages, hostile requests, concurrent serving."""

from __future__ import annotations

import http.client
import json
import os
import random
import threading

import pytest

import datakern as dk
from datakern import ml
from datakern.roles.tokens import generate_secret, issue_token

pytestmark = pytest.mark.adversary

ROW = {"customer_id": "c1", "tenure": 3, "tickets": 6}
FLIPS = int(os.environ.get("DK_FUZZ_SEEDS", "300"))


def test_random_byte_flips_never_load_silently(churn_package):
    """Every corruption is either harmless (zip padding) or a PackageIntegrityError."""
    pkg = churn_package()
    data = pkg.to_bytes()
    rng = random.Random(0)
    outcomes = {"rejected": 0, "identical": 0}
    for _ in range(FLIPS):
        corrupt = bytearray(data)
        for _ in range(rng.randint(1, 4)):
            corrupt[rng.randrange(len(corrupt))] ^= 1 << rng.randrange(8)
        try:
            loaded = ml.ModelPackage.from_bytes(bytes(corrupt))
        except dk.PackageIntegrityError:
            outcomes["rejected"] += 1
            continue
        # Only bytes outside the hashed content (e.g. zip metadata) may change.
        assert loaded.fingerprint == pkg.fingerprint
        assert loaded.predict([ROW]) == pkg.predict([ROW])
        outcomes["identical"] += 1
    assert outcomes["rejected"] > FLIPS * 0.5


def _raw(port: int, method: str, path: str, body: bytes = b"", headers: dict | None = None) -> int:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    conn.request(method, path, body=body, headers=headers or {})
    status = conn.getresponse().status
    conn.close()
    return status


def test_hostile_requests_get_clean_errors(churn_package):
    secret = generate_secret()
    server = ml.serve_models(ml.Predictor(churn_package()), secret=secret)
    port = server.server_address[1]
    auth = {
        "Authorization": "Bearer "
        + issue_token(dk.Principal("a", [dk.Role.DATA_ANALYST]), secret, audience=ml.serving.SERVING_AUDIENCE)
    }
    try:
        cases = [
            (b"{", 400),
            (b"[]", 400),
            (json.dumps({"instances": "x"}).encode(), 400),
            (json.dumps({"instances": [1, 2]}).encode(), 400),
            (json.dumps({"instances": [{"customer_id": 1}]}).encode(), 422),
            (json.dumps({"instances": [{**ROW, "tenure": "3"}]}).encode(), 422),
            (json.dumps({"instances": [{**ROW, "extra": "x" * 1000}]}).encode(), 422),
            (json.dumps({"instances": [ROW] * 10_001}).encode(), 413),
        ]
        for body, expected in cases:
            assert _raw(port, "POST", "/v1/models/churn:predict", body, {**auth}) == expected, body[:60]
        assert (
            _raw(port, "POST", "/v1/models/churn:predict", b"x", {**auth, "Content-Length": "999999999"})
            == 413
        )
        assert _raw(port, "POST", "/v1/models/churn:predict", b"x", {**auth, "Content-Length": "abc"}) == 400
        assert _raw(port, "POST", "/v1/models/../../etc:predict", b"{}", auth) == 404
        assert _raw(port, "GET", "/v1/models/churn") == 401
        assert _raw(port, "DELETE", "/v1/models/churn", headers=auth) == 501
        rng = random.Random(1)
        for _ in range(50):
            junk = bytes(rng.randrange(256) for _ in range(rng.randint(1, 200)))
            assert _raw(port, "POST", "/v1/models/churn:predict", junk, auth) in (400, 422)
        assert _raw(port, "GET", "/healthz") == 200  # still serving
    finally:
        server.shutdown()


def test_concurrent_predictions_keep_exact_counters(churn_package):
    predictor = ml.Predictor(churn_package())
    expected = predictor.package.predict([ROW])
    errors: list[BaseException] = []

    def worker() -> None:
        try:
            for _ in range(200):
                assert predictor.predict([ROW]) == expected
        except BaseException as exc:  # surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    stats = predictor.stats()
    assert stats["requests"] == stats["rows"] == 1600


def test_a_package_cannot_name_code_to_import(churn_package):
    """Rewriting model.json to point at another class (with a recomputed manifest) is refused."""
    import hashlib
    import io
    import zipfile

    from datakern._canonical import fingerprint
    from datakern.ml.packaging import MANIFEST

    src = zipfile.ZipFile(io.BytesIO(churn_package().to_bytes()))
    files = {n: src.read(n) for n in src.namelist()}
    for module, qualname in [
        ("subprocess", "Popen"),
        ("datakern.ml.models", "LogisticRegression.__init__"),
        ("datakern.deploy.worker", "CallableRef"),
    ]:
        spec = json.loads(files["model.json"])
        spec["ref"] = {"module": module, "qualname": qualname}
        files["model.json"] = json.dumps(spec).encode()
        manifest = json.loads(files[MANIFEST])
        manifest["files"]["model.json"] = hashlib.sha256(files["model.json"]).hexdigest()
        header = {k: manifest[k] for k in ("format", "name", "version", "flavor")}
        manifest["fingerprint"] = fingerprint({**header, "files": manifest["files"]})
        files[MANIFEST] = json.dumps(manifest).encode()
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            for n, c in files.items():
                zf.writestr(n, c)
        with pytest.raises(dk.ModelError):
            ml.ModelPackage.from_bytes(buf.getvalue())
