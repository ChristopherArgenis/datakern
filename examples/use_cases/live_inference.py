"""Use case 3 — live inference monitoring over binary telemetry with a drift alert.

A scoring service validates every request against its inference contract,
scores it and emits one compact binary frame per prediction (latency and
score, 16 bytes) into a ring buffer: the hot path never waits on the network.
Halfway through, the input distribution shifts; a rolling monitor compares it
against the training reference and emits a ``drift_alert`` lifecycle event.

A dashboard (here: a WebSocket client with an analyst token) receives the
binary frames and the JSON events live.

Run it::

    PYTHONPATH=src python examples/use_cases/live_inference.py
"""

from __future__ import annotations

import asyncio
import json
import math
import random
import statistics
import struct
import threading
import time
from collections import deque
from typing import Any

import datakern as dk
from datakern.roles import generate_secret, issue_token
from datakern.roles.scientist import InferenceContract
from datakern.telemetry import TELEMETRY_AUDIENCE, TelemetryServer, TelemetryStream
from datakern.telemetry.serializers import decode_frame

ANALYST = dk.Principal("bob", [dk.Role.DATA_ANALYST])
KIND_PREDICTION = 2
PREDICTION = struct.Struct(">ff")  # latency_ms, score

MODEL = {"w_tenure": -3.1, "w_tickets": 3.4, "bias": 0.2}


def inference_contract() -> InferenceContract:
    request = dk.Contract.define(
        "cnt_churn_request", "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "tenure_months", "type": "int64", "min": 0, "max": 600},
            {"name": "support_tickets", "type": "int64", "min": 0},
        ],
    )  # fmt: skip
    output = dk.Contract.define(
        "cnt_churn_score", "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "churn_score", "type": "float64", "min": 0, "max": 1},
        ],
    )  # fmt: skip
    return InferenceContract("churn", "2.0.0", request, output)


def score(row: dict[str, Any]) -> float:
    z = MODEL["w_tenure"] * row["tenure_months"] / 60 + MODEL["w_tickets"] * row["support_tickets"] / 8
    return 1 / (1 + math.exp(-(z + MODEL["bias"])))


class DriftMonitor:
    """Rolling mean of one feature compared with its training reference (z-test on the window mean)."""

    def __init__(self, feature: str, reference: list[float], *, window: int = 100, sigmas: float = 4.0):
        self.feature = feature
        self.mu = statistics.fmean(reference)
        self.sd = statistics.pstdev(reference)
        self.window: deque[float] = deque(maxlen=window)
        self.sigmas = sigmas

    def observe(self, row: dict[str, Any]) -> float | None:
        """Return the shift in sigmas once the window is full and drifted, else ``None``."""
        self.window.append(float(row[self.feature]))
        if len(self.window) < (self.window.maxlen or 0):
            return None
        z = (statistics.fmean(self.window) - self.mu) / (self.sd / math.sqrt(len(self.window)))
        return z if abs(z) >= self.sigmas else None


def traffic(n: int, *, shift_at: int, seed: int = 5) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        tickets = rng.randint(0, 8) if i < shift_at else rng.randint(5, 12)  # an outage floods support
        rows.append(
            {"customer_id": f"c{i:05d}", "tenure_months": rng.randint(0, 60), "support_tickets": tickets}
        )
    return rows


def _dashboard(url: str, token: str, expected: int, out: dict[str, Any], ready: threading.Event) -> None:
    from websockets.asyncio.client import connect

    async def run() -> None:
        async with connect(
            f"{url}/streams/inference", additional_headers={"Authorization": f"Bearer {token}"}
        ) as ws:
            json.loads(await ws.recv())  # subscribed
            ready.set()
            while out["predictions"] < expected:
                message = await asyncio.wait_for(ws.recv(), timeout=30)
                if isinstance(message, bytes):
                    frame = decode_frame(message)
                    latency_ms, _ = PREDICTION.unpack(frame.payload)
                    out["predictions"] += 1
                    out["max_latency_ms"] = max(out["max_latency_ms"], latency_ms)
                else:
                    out["events"].append(json.loads(message))

    asyncio.run(run())


def main(*, requests: int = 600, shift_at: int = 300, verbose: bool = True) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    contract = inference_contract()
    reference = [float(r["support_tickets"]) for r in traffic(2000, shift_at=10**9, seed=99)]
    monitor = DriftMonitor("support_tickets", reference)

    secret = generate_secret()
    server = TelemetryServer(port=0, secret=secret)
    stream = server.register(TelemetryStream("inference", capacity=8192))
    received: dict[str, Any] = {"predictions": 0, "events": [], "max_latency_ms": 0.0}
    alert_at = None
    emit_ns: list[int] = []
    with server:
        ready = threading.Event()
        token = issue_token(ANALYST, secret, audience=TELEMETRY_AUDIENCE, ttl_s=300)
        client = threading.Thread(
            target=_dashboard, args=(server.url, token, requests, received, ready), daemon=True
        )
        client.start()
        ready.wait(10)
        stream.emit_event("model_loaded", model="churn", version="2.0.0", contract=contract.fingerprint[:12])
        for i, row in enumerate(traffic(requests, shift_at=shift_at)):
            t0 = time.perf_counter()
            (valid,) = contract.validate_input([row])
            (out,) = contract.validate_output(
                [{"customer_id": valid["customer_id"], "churn_score": score(valid)}]
            )
            latency_ms = (time.perf_counter() - t0) * 1000
            e0 = time.perf_counter_ns()
            stream.emit(PREDICTION.pack(latency_ms, out["churn_score"]), kind=KIND_PREDICTION)
            emit_ns.append(time.perf_counter_ns() - e0)
            shift = monitor.observe(row)
            if shift is not None and alert_at is None:
                alert_at = i
                stream.emit_event("drift_alert", feature="support_tickets", sigmas=round(shift, 2), request=i)
                say(f"request {i}: drift alert on support_tickets ({shift:+.1f} sigma)")
            time.sleep(0.0005)  # ~2k req/s of traffic
        client.join(30)

    alerts = [e for e in received["events"] if e["event"] == "drift_alert"]
    emit_ns.sort()
    say(f"dashboard received {received['predictions']} binary predictions, events: "
        f"{[e['event'] for e in received['events']]}")  # fmt: skip
    say(f"emit p99: {emit_ns[int(len(emit_ns) * 0.99)] / 1000:.1f} us (hot path never touches the socket)")
    return {
        "predictions_received": received["predictions"],
        "events": [e["event"] for e in received["events"]],
        "drift_alerts": alerts,
        "alert_at": alert_at,
        "shift_at": shift_at,
        "emit_p99_us": emit_ns[int(len(emit_ns) * 0.99)] / 1000,
    }


if __name__ == "__main__":
    main()
