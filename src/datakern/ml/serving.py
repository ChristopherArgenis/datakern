"""Decoupled serving: batch, synchronous RPC and real-time streaming (Layer 3).

All three modes share one :class:`Predictor`, which wraps a
:class:`~datakern.ml.packaging.ModelPackage` (input contract → transformation →
model → output contract) and adds counters, latency percentiles, telemetry
frames and an optional online :class:`DriftMonitor`:

* **batch**: :func:`batch_predict` scores any iterable of rows (or a
  ``LazyFrame``) in chunks; workspaces commit the result with its lineage;
* **RPC**: :func:`serve_models` starts a token-authenticated HTTP/JSON server
  (``POST /v1/models/<name>:predict``); :class:`ModelClient` calls it;
* **streaming**: :class:`StreamScorer` scores events as they arrive (sync
  iterator or ``asyncio`` queue) and publishes one binary telemetry frame per
  prediction, plus ``drift_alert`` events, through a ``TelemetryStream``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import struct
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from datakern._tabular import to_records
from datakern.core.exceptions import ContractViolationError, ModelError, PermissionDeniedError, ServingError
from datakern.ml.evaluation import PageHinkley, psi
from datakern.ml.packaging import ModelPackage

SERVING_AUDIENCE = "datakern-serving"
MAX_REQUEST_BYTES = 8 * 1024 * 1024
MAX_INSTANCES = 10_000
KIND_PREDICTION = 2
#: Binary prediction frame: latency (ms, float32), rows (uint32), first numeric output (float64, NaN if none).
PREDICTION_FRAME = struct.Struct(">fId")


# --------------------------------------------------------------------------- #
# Online drift
# --------------------------------------------------------------------------- #
class DriftMonitor:
    """Online data drift (PSI over a sliding window) and concept drift (Page-Hinkley on errors).

    ``observe(rows)`` returns new alerts; a feature alerts once and re-arms when
    its PSI falls below half the threshold. ``observe_outcome(error)`` feeds
    realized errors (e.g. 0/1 misclassification) when labels arrive later.
    """

    def __init__(
        self,
        reference: Sequence[Mapping[str, Any]],
        features: Sequence[str],
        *,
        window: int = 500,
        check_every: int = 100,
        psi_threshold: float = 0.2,
        bins: int = 10,
        page_hinkley: PageHinkley | None = None,
    ) -> None:
        if not reference:
            raise ModelError("drift monitor needs reference rows")
        if window < 10 or check_every < 1:
            raise ModelError("window must be >= 10 and check_every >= 1")
        self.reference = {f: [r.get(f) for r in reference] for f in features}
        self.features = tuple(features)
        self.window: dict[str, deque[Any]] = {f: deque(maxlen=window) for f in features}
        self.check_every, self.psi_threshold, self.bins = check_every, psi_threshold, bins
        self.seen = 0
        self.drifting: set[str] = set()
        self.last_psi: dict[str, float] = {}
        self.page_hinkley = page_hinkley or PageHinkley()
        self._lock = threading.Lock()

    def observe(self, rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        alerts: list[dict[str, Any]] = []
        with self._lock:
            for row in rows:
                for f in self.features:
                    self.window[f].append(row.get(f))
                self.seen += 1
                full = len(self.window[self.features[0]]) == self.window[self.features[0]].maxlen
                if full and self.seen % self.check_every == 0:
                    alerts.extend(self._check())
        return alerts

    def _check(self) -> list[dict[str, Any]]:
        alerts = []
        for f in self.features:
            value = psi(self.reference[f], list(self.window[f]), bins=self.bins)
            self.last_psi[f] = value
            if value > self.psi_threshold and f not in self.drifting:
                self.drifting.add(f)
                alerts.append(
                    {"kind": "data_drift", "feature": f, "psi": round(value, 4), "rows_seen": self.seen}
                )
            elif value < self.psi_threshold / 2:
                self.drifting.discard(f)
        return alerts

    def observe_outcome(self, error: float) -> dict[str, Any] | None:
        with self._lock:
            if self.page_hinkley.update(float(error)):
                return {"kind": "concept_drift", "rows_seen": self.seen}
        return None


# --------------------------------------------------------------------------- #
# Predictor
# --------------------------------------------------------------------------- #
class Predictor:
    """Thread-safe serving wrapper around a model package."""

    def __init__(
        self,
        package: ModelPackage,
        *,
        stream: Any = None,
        monitor: DriftMonitor | None = None,
        latency_window: int = 2048,
    ) -> None:
        self.package = package
        self.stream = stream
        self.monitor = monitor
        self._latencies: deque[float] = deque(maxlen=latency_window)
        self._lock = threading.Lock()
        self.counters = {"requests": 0, "rows": 0, "rejected": 0, "errors": 0, "drift_alerts": 0}
        self._numeric_output = next(
            (f.name for f in package.contract.output.schema.fields if f.type.is_numeric), None
        )
        if stream is not None:
            stream.emit_event(
                "model_loaded",
                model=package.name,
                version=package.version,
                fingerprint=package.fingerprint[:12],
            )

    @property
    def name(self) -> str:
        return self.package.name

    def predict(self, rows: Any) -> list[dict[str, Any]]:
        return self._predict(rows, count_rejected=True)

    def _predict(self, rows: Any, *, count_rejected: bool) -> list[dict[str, Any]]:
        if self.monitor is not None:
            # The monitor needs row mappings; columnar or frame inputs are converted once here.
            with contextlib.suppress(TypeError):
                rows = to_records(rows)
        t0 = time.perf_counter()
        try:
            out = self.package.predict(rows)
        except ContractViolationError:
            if count_rejected:
                self._count("rejected")
            raise
        except Exception:
            self._count("errors")
            raise
        latency_ms = (time.perf_counter() - t0) * 1000
        with self._lock:
            self.counters["requests"] += 1
            self.counters["rows"] += len(out)
            self._latencies.append(latency_ms)
        if self.stream is not None:
            first = out[0].get(self._numeric_output) if out and self._numeric_output else None
            value = float(first) if isinstance(first, (int, float)) else math.nan
            self.stream.emit(PREDICTION_FRAME.pack(latency_ms, len(out), value), kind=KIND_PREDICTION)
        if self.monitor is not None:
            for alert in self.monitor.observe(rows):
                self._alert(alert)
        return out

    def _alert(self, alert: dict[str, Any]) -> None:
        self._count("drift_alerts")
        if self.stream is not None:
            self.stream.emit_event("drift_alert", model=self.package.ref, **alert)

    def report_outcome(self, error: float) -> dict[str, Any] | None:
        """Feed a realized error (once the label is known) to the concept-drift detector."""
        if self.monitor is None:
            return None
        alert = self.monitor.observe_outcome(error)
        if alert is not None:
            self._alert(alert)
        return alert

    def _count(self, key: str) -> None:
        with self._lock:
            self.counters[key] += 1

    def stats(self) -> dict[str, Any]:
        with self._lock:
            lat = sorted(self._latencies)
            counters = dict(self.counters)
        pct = {}
        for q in (50, 95, 99):
            pct[f"p{q}_ms"] = lat[min(len(lat) - 1, int(len(lat) * q / 100))] if lat else None
        return {**counters, **pct}

    def describe(self) -> dict[str, Any]:
        info = self.package.describe()
        return {
            k: info[k] for k in ("name", "version", "fingerprint", "flavor", "input", "output", "contract")
        }


# --------------------------------------------------------------------------- #
# Batch
# --------------------------------------------------------------------------- #
def batch_predict(
    predictor: Predictor | ModelPackage, rows: Iterable[Mapping[str, Any]] | Any, *, chunk_size: int = 1000
) -> Iterator[dict[str, Any]]:
    """Score ``rows`` (any iterable, or a ``LazyFrame``) in chunks; yields output rows in order."""
    if chunk_size < 1:
        raise ModelError("chunk_size must be >= 1")
    source = rows.iter_rows() if hasattr(rows, "iter_rows") else iter(rows)
    chunk: list[dict[str, Any]] = []
    for row in source:
        chunk.append(dict(row))
        if len(chunk) == chunk_size:
            yield from predictor.predict(chunk)
            chunk = []
    if chunk:
        yield from predictor.predict(chunk)


# --------------------------------------------------------------------------- #
# Synchronous RPC (HTTP/JSON)
# --------------------------------------------------------------------------- #
def _jsonable(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    return str(value)


def serve_models(
    predictors: Predictor | Iterable[Predictor],
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    secret: bytes,
    policy: Any = None,
) -> ThreadingHTTPServer:
    """Start a token-authenticated model server in a background thread.

    Callers need a token with audience ``datakern-serving`` whose principal
    holds ``model:invoke``. Routes: ``GET /healthz`` (no auth),
    ``GET /v1/models``, ``GET /v1/models/<name>`` and
    ``POST /v1/models/<name>:predict`` with ``{"instances": [...]}``.
    Contract violations answer 422 with the violation counts; internal errors
    answer 500 without details. ``server.shutdown()`` stops it.
    """
    from datakern.roles.rbac import Permission, Policy
    from datakern.roles.tokens import InvalidTokenError, verify_token

    table = {p.name: p for p in ([predictors] if isinstance(predictors, Predictor) else predictors)}
    if not table:
        raise ModelError("serve_models needs at least one predictor")
    active_policy = policy or Policy.default()

    class Handler(BaseHTTPRequestHandler):
        server_version = "datakern-serving"

        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _reply(self, code: int, payload: Mapping[str, Any]) -> None:
            body = json.dumps(payload, default=_jsonable).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _authorized(self) -> bool:
            token = self.headers.get("Authorization", "").removeprefix("Bearer ").strip()
            try:
                principal = verify_token(token, secret, audience=SERVING_AUDIENCE)
                active_policy.check(principal, Permission.MODEL_INVOKE)
            except InvalidTokenError:
                self._reply(401, {"error": "invalid or missing token"})
                return False
            except PermissionDeniedError:
                self._reply(403, {"error": "forbidden"})
                return False
            return True

        def _predictor(self, name: str) -> Predictor | None:
            found = table.get(name)
            if found is None:
                self._reply(404, {"error": f"unknown model {name!r}"})
            return found

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._reply(200, {"status": "ok", "models": sorted(table)})
                return
            if not self.path.startswith("/v1/models") or not self._authorized():
                if not self.path.startswith("/v1/models"):
                    self._reply(404, {"error": "not found"})
                return
            rest = self.path.removeprefix("/v1/models").strip("/")
            if not rest:
                self._reply(200, {"models": [p.describe() for p in table.values()]})
                return
            found = self._predictor(rest)
            if found is not None:
                self._reply(200, {**found.describe(), "stats": found.stats()})

        def do_POST(self) -> None:
            if not (self.path.startswith("/v1/models/") and self.path.endswith(":predict")):
                self._reply(404, {"error": "not found"})
                return
            if not self._authorized():
                return
            found = self._predictor(self.path.removeprefix("/v1/models/").removesuffix(":predict"))
            if found is None:
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._reply(400, {"error": "invalid Content-Length"})
                return
            if length <= 0 or length > MAX_REQUEST_BYTES:
                self._reply(413, {"error": "request too large or empty"})
                return
            try:
                body = json.loads(self.rfile.read(length))
                instances = body["instances"]
                if not isinstance(instances, list) or not all(isinstance(i, dict) for i in instances):
                    raise TypeError
            except (ValueError, KeyError, TypeError):
                self._reply(400, {"error": 'body must be {"instances": [ {...}, ... ]}'})
                return
            if not instances or len(instances) > MAX_INSTANCES:
                self._reply(413, {"error": f"send between 1 and {MAX_INSTANCES} instances"})
                return
            try:
                predictions = found.predict(instances)
            except ContractViolationError as exc:
                counts = exc.report.counts_by_code() if exc.report is not None else {}
                self._reply(422, {"error": "contract violation", "violations": counts})
                return
            except Exception:
                self._reply(500, {"error": "prediction failed"})
                return
            pkg = found.package
            self._reply(
                200,
                {
                    "model": pkg.name,
                    "version": pkg.version,
                    "fingerprint": pkg.fingerprint,
                    "predictions": predictions,
                },
            )

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, name="datakern-serving", daemon=True).start()
    return server


class ModelClient:
    """Minimal client for :func:`serve_models`."""

    def __init__(self, base_url: str, *, token: str, timeout_s: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout_s = timeout_s

    def _call(self, method: str, path: str, payload: Any = None) -> dict[str, Any]:
        data = None if payload is None else json.dumps(payload, default=_jsonable).encode()
        req = urllib.request.Request(self.base_url + path, data=data, method=method)
        req.add_header("Authorization", f"Bearer {self.token}")
        req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                result: dict[str, Any] = json.loads(resp.read())
                return result
        except urllib.error.HTTPError as exc:
            try:
                detail = json.loads(exc.read())
            except ValueError:
                detail = {"error": exc.reason}
            if exc.code in (401, 403):
                raise PermissionDeniedError(f"model server refused the call ({exc.code}): {detail}") from None
            raise ServingError(f"model server answered {exc.code}: {detail}") from None

    def health(self) -> dict[str, Any]:
        return self._call("GET", "/healthz")

    def models(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = self._call("GET", "/v1/models")["models"]
        return out

    def describe(self, name: str) -> dict[str, Any]:
        return self._call("GET", f"/v1/models/{name}")

    def predict(self, name: str, instances: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = self._call(
            "POST", f"/v1/models/{name}:predict", {"instances": list(instances)}
        )["predictions"]
        return out


# --------------------------------------------------------------------------- #
# Streaming
# --------------------------------------------------------------------------- #
class StreamScorer:
    """Score events one by one (or in micro-batches) as they arrive.

    Each event is a row for the model's input contract. An event that violates
    the contract is not fatal: it is counted, reported as a ``rejected`` event
    and skipped, so one bad producer cannot stop the stream.
    """

    def __init__(self, predictor: Predictor, *, micro_batch: int = 1) -> None:
        if micro_batch < 1:
            raise ModelError("micro_batch must be >= 1")
        self.predictor = predictor
        self.micro_batch = micro_batch
        self.rejected = 0

    def _score(self, batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
        try:
            # A multi-event batch is retried event by event, so only single events count as rejected.
            return self.predictor._predict(batch, count_rejected=len(batch) == 1)
        except ContractViolationError as exc:
            if len(batch) > 1:  # isolate the bad event(s)
                out = []
                for row in batch:
                    out.extend(self._score([row]))
                return out
            self.rejected += 1
            if self.predictor.stream is not None:
                counts = exc.report.counts_by_code() if exc.report is not None else {}
                self.predictor.stream.emit_event(
                    "rejected", model=self.predictor.package.ref, violations=counts
                )
            return []

    def process(self, events: Iterable[Mapping[str, Any]]) -> Iterator[dict[str, Any]]:
        batch: list[dict[str, Any]] = []
        for event in events:
            batch.append(dict(event))
            if len(batch) == self.micro_batch:
                yield from self._score(batch)
                batch = []
        if batch:
            yield from self._score(batch)

    async def aprocess(self, events: AsyncIterator[Mapping[str, Any]]) -> AsyncIterator[dict[str, Any]]:
        batch: list[dict[str, Any]] = []
        async for event in events:
            batch.append(dict(event))
            if len(batch) == self.micro_batch:
                for out in self._score(batch):
                    yield out
                batch = []
                await asyncio.sleep(0)
        for out in self._score(batch) if batch else []:
            yield out

    async def run(self, inbox: asyncio.Queue[Any], outbox: asyncio.Queue[Any] | None = None) -> int:
        """Consume ``inbox`` until a ``None`` sentinel; put predictions on ``outbox``. Returns the count."""

        async def events() -> AsyncIterator[Mapping[str, Any]]:
            while True:
                item = await inbox.get()
                if item is None:
                    return
                yield item

        n = 0
        async for out in self.aprocess(events()):
            n += 1
            if outbox is not None:
                await outbox.put(out)
        return n


__all__ = [
    "KIND_PREDICTION",
    "PREDICTION_FRAME",
    "SERVING_AUDIENCE",
    "DriftMonitor",
    "ModelClient",
    "Predictor",
    "StreamScorer",
    "batch_predict",
    "serve_models",
]
