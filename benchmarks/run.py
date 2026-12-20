"""datakern benchmarks: latency and throughput against traditional baselines.

Each benchmark pits a datakern mechanism against the simple approach it
replaces, implemented here with the standard library so both sides run on the
same machine, interpreter and data:

==========================  ==========================================  =====================================
Benchmark                   datakern                                    Baseline ("traditional")
==========================  ==========================================  =====================================
telemetry_producer          emit into the ring buffer                   synchronous send to the consumer
telemetry_delivery          WebSocket push from the ring buffer         HTTP polling every 100 ms
pipeline_recovery           re-run resumes from node checkpoints        re-run recomputes the whole DAG
state_versioning            content-addressed snapshots (dedup + zlib)  copy every dataset per version
validation                  contract validation throughput              (absolute numbers)
hybrid_dispatch             per-call overhead of each compute target    in-process function call
==========================  ==========================================  =====================================

Usage::

    PYTHONPATH=src python benchmarks/run.py                 # full run, ~1-2 min
    PYTHONPATH=src python benchmarks/run.py --quick --check # CI smoke: small sizes + sanity assertions
    PYTHONPATH=src python benchmarks/run.py --only telemetry_producer --json out.json

Numbers depend on the machine; ``--json`` records the environment with them.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import platform
import random
import shutil
import socket
import statistics
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bench_nodes

import datakern as dk
from datakern.core.checkpoint import LocalCheckpointStore
from datakern.core.exceptions import NodeExecutionError
from datakern.telemetry import TelemetryServer, TelemetryStream

Result = dict[str, Any]


def pct(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def ms(seconds: float) -> float:
    return round(seconds * 1000, 3)


def us(seconds: float) -> float:
    return round(seconds * 1e6, 2)


# --------------------------------------------------------------------------- #
# 1. Producer cost: ring buffer vs synchronous send to a slow consumer
# --------------------------------------------------------------------------- #
def bench_telemetry_producer(quick: bool) -> Result:
    n = 20_000 if quick else 200_000
    payload = {"score": 0.731, "label": "churn", "model": "v3"}

    # datakern: the producer only touches the ring buffer; a consumer drains it.
    stream = TelemetryStream("bench", capacity=4096)
    sub = stream.subscribe()
    stop = threading.Event()

    def ring_consumer() -> None:
        while not stop.is_set():
            sub.poll()
            time.sleep(0.001)

    consumer = threading.Thread(target=ring_consumer, daemon=True)
    consumer.start()
    lat: list[float] = []
    start = time.perf_counter()
    for i in range(n):
        t = time.perf_counter()
        stream.emit_event("prediction", i=i, **payload)
        lat.append(time.perf_counter() - t)
    ring_total = time.perf_counter() - start
    stop.set()
    consumer.join()

    # baseline: every event is written synchronously to a consumer that reads slowly
    # (the same 1 ms pause per read as the ring consumer above).
    left, right = socket.socketpair()
    left.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 64 * 1024)
    stop2 = threading.Event()

    def slow_reader() -> None:
        right.settimeout(0.2)
        while not stop2.is_set():
            try:
                right.recv(4 * 1024)  # a consumer slower than the producer: ~4 MB/s
            except (TimeoutError, OSError):
                continue
            time.sleep(0.001)  # e.g. a dashboard rendering between reads

    reader = threading.Thread(target=slow_reader, daemon=True)
    reader.start()
    base_lat: list[float] = []
    start = time.perf_counter()
    for i in range(n):
        t = time.perf_counter()
        left.sendall(json.dumps({"event": "prediction", "i": i, **payload}).encode() + b"\n")
        base_lat.append(time.perf_counter() - t)
    sync_total = time.perf_counter() - start
    stop2.set()
    reader.join()
    left.close()
    right.close()
    return {
        "events": n,
        "datakern": {
            "events_per_s": round(n / ring_total),
            "emit_p50_us": us(pct(lat, 0.5)),
            "emit_p99_us": us(pct(lat, 0.99)),
            "emit_max_ms": ms(max(lat)),
            "dropped_for_slow_consumer": sub.dropped,
        },
        "baseline_sync_send": {
            "events_per_s": round(n / sync_total),
            "emit_p50_us": us(pct(base_lat, 0.5)),
            "emit_p99_us": us(pct(base_lat, 0.99)),
            "emit_max_ms": ms(max(base_lat)),
        },
        "speedup_throughput": round(sync_total / ring_total, 1),
    }


# --------------------------------------------------------------------------- #
# 2. Delivery latency: WebSocket push vs HTTP polling
# --------------------------------------------------------------------------- #
def bench_telemetry_delivery(quick: bool) -> Result:
    n, rate = (300, 1000) if quick else (2000, 1000)

    def produce(stream: TelemetryStream, sent: dict[int, float]) -> None:
        for i in range(n):
            sent[i] = time.perf_counter()
            stream.emit_event("tick", i=i)
            time.sleep(1 / rate)

    # datakern WebSocket push
    from websockets.asyncio.client import connect

    server = TelemetryServer(port=0, insecure_no_auth=True, poll_interval_s=0.001)
    stream = server.register(TelemetryStream("bench", capacity=8192))
    sent: dict[int, float] = {}
    push_lat: list[float] = []
    with server:

        async def client() -> None:
            async with connect(f"{server.url}/streams/bench") as ws:
                await ws.recv()
                producer = threading.Thread(target=produce, args=(stream, sent))
                producer.start()
                while len(push_lat) < n:
                    msg = json.loads(await ws.recv())
                    if msg.get("event") == "tick":
                        push_lat.append(time.perf_counter() - sent[msg["i"]])
                producer.join()

        asyncio.run(client())

    # baseline: the same buffer exposed over HTTP, polled every 100 ms
    poll_stream = TelemetryStream("poll", capacity=8192)
    poll_sent: dict[int, float] = {}
    poll_lat: list[float] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            pass

        def do_GET(self) -> None:
            since = int(self.path.rsplit("=", 1)[1])
            items, nxt, _ = poll_stream.buffer.read_since(since)
            events = [json.loads(dk.telemetry.decode_frame(raw).payload) for raw in items]
            body = json.dumps({"next": nxt, "events": events}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    import urllib.request

    producer = threading.Thread(target=produce, args=(poll_stream, poll_sent))
    producer.start()
    seq = 0
    while len(poll_lat) < n:
        with urllib.request.urlopen(f"http://127.0.0.1:{http.server_address[1]}/events?since={seq}") as r:
            data = json.loads(r.read())
        now = time.perf_counter()
        seq = data["next"]
        poll_lat.extend(now - poll_sent[e["i"]] for e in data["events"])
        time.sleep(0.1)
    producer.join()
    http.shutdown()
    return {
        "events": n,
        "rate_hz": rate,
        "datakern_websocket": {"p50_ms": ms(pct(push_lat, 0.5)), "p99_ms": ms(pct(push_lat, 0.99))},
        "baseline_http_poll_100ms": {"p50_ms": ms(pct(poll_lat, 0.5)), "p99_ms": ms(pct(poll_lat, 0.99))},
    }


# --------------------------------------------------------------------------- #
# 3. Recovery after a failure: checkpoints vs recompute everything
# --------------------------------------------------------------------------- #
def _recovery_dag(work_ms: float, width: int, fail: dict[str, bool]) -> dk.DAG:
    dag = dk.DAG("recovery")
    for i in range(width):
        dag.add(f"extract_{i}", bench_nodes.make_work(work_ms, i))
        dag.add(f"transform_{i}", bench_nodes.make_step(work_ms), depends_on=[f"extract_{i}"])

    def report(**parts: Any) -> int:
        if fail.get("report"):
            raise RuntimeError("flaky sink")
        return sum(parts.values())

    dag.add("report", report, depends_on=[f"transform_{i}" for i in range(width)])
    return dag


def bench_pipeline_recovery(quick: bool) -> Result:
    work_ms, width = (20, 4) if quick else (100, 8)
    fail = {"report": True}

    def timed_run(engine: dk.Engine, dag: dk.DAG) -> float:
        start = time.perf_counter()
        with contextlib.suppress(NodeExecutionError):  # the first run fails on purpose
            engine.run(dag)
        return time.perf_counter() - start

    results = {}
    with tempfile.TemporaryDirectory(prefix="dk-bench-") as tmp:
        for label, store in (
            ("datakern_checkpoints", LocalCheckpointStore(Path(tmp) / "checkpoints")),  # on disk
            ("baseline_recompute", None),
        ):
            fail["report"] = True
            engine = dk.Engine(checkpoints=store)
            dag = _recovery_dag(work_ms, width, fail)
            first = timed_run(engine, dag)  # fails at the sink after all the work
            fail["report"] = False
            recovery = timed_run(engine, dag)
            results[label] = {"first_run_ms": ms(first), "recovery_run_ms": ms(recovery)}
    base = results["baseline_recompute"]["recovery_run_ms"]
    mine = results["datakern_checkpoints"]["recovery_run_ms"]
    overhead = (
        results["datakern_checkpoints"]["first_run_ms"] / results["baseline_recompute"]["first_run_ms"] - 1
    )
    return {
        "nodes": 2 * width + 1,
        "work_per_node_ms": work_ms,
        **results,
        "recovery_speedup": round(base / max(mine, 0.001), 1),
        "checkpoint_overhead_first_run_pct": round(100 * overhead, 1),
    }


# --------------------------------------------------------------------------- #
# 4. Versioning datasets: content-addressed store vs copy-per-version
# --------------------------------------------------------------------------- #
def bench_state_versioning(quick: bool) -> Result:
    rows_per_ds, datasets, versions = (2_000, 5, 8) if quick else (20_000, 5, 20)
    rng = random.Random(0)
    tables = {
        f"table_{d}": [
            {"id": i, "value": rng.random(), "cat": rng.choice("abcde")} for i in range(rows_per_ds)
        ]
        for d in range(datasets)
    }
    tmp = Path(tempfile.mkdtemp(prefix="dk-bench-"))
    try:
        repo = dk.Repository.init(tmp / "repo")
        copies = tmp / "copies"
        dk_time = copy_time = 0.0
        for v in range(versions):
            changed = f"table_{v % datasets}"  # each version touches one table
            if v:
                for row in rng.sample(tables[changed], max(1, rows_per_ds // 100)):
                    row["value"] = rng.random()
            start = time.perf_counter()
            repo.commit(f"v{v}", data=tables if v == 0 else {changed: tables[changed]})
            dk_time += time.perf_counter() - start

            start = time.perf_counter()  # traditional: a full copy of every table per version
            target = copies / f"v{v}"
            target.mkdir(parents=True)
            for name, rows in tables.items():
                with (target / f"{name}.jsonl").open("w") as fh:
                    for row in rows:
                        fh.write(json.dumps(row) + "\n")
            copy_time += time.perf_counter() - start

        def size(path: Path) -> int:
            return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())

        start = time.perf_counter()
        repo.checkout("main")
        old = repo.read("table_0", "HEAD~5" if versions > 5 else "HEAD~1")
        read_old_s = time.perf_counter() - start
        assert old
        dk_bytes, copy_bytes = size(repo.dir), size(copies)
        return {
            "datasets": datasets,
            "rows_per_dataset": rows_per_ds,
            "versions": versions,
            "datakern": {
                "bytes": dk_bytes,
                "write_s": round(dk_time, 3),
                "read_old_version_ms": ms(read_old_s),
            },
            "baseline_copy_per_version": {"bytes": copy_bytes, "write_s": round(copy_time, 3)},
            "storage_ratio": round(copy_bytes / dk_bytes, 1),
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# --------------------------------------------------------------------------- #
# 5. Contract validation throughput
# --------------------------------------------------------------------------- #
def bench_validation(quick: bool) -> Result:
    n = 20_000 if quick else 200_000
    contract = dk.Contract.load(Path(__file__).resolve().parents[1] / "configs" / "contracts.default.json")
    rng = random.Random(1)
    rows = [
        {"user_id": f"u{i}", "session_count": rng.randint(0, 99), "churn_probability": rng.random()}
        for i in range(n)
    ]
    start = time.perf_counter()
    report = dk.validate(rows, contract)
    validate_s = time.perf_counter() - start
    assert report.ok
    start = time.perf_counter()
    manifest = dk.build_manifest(rows, contract)
    certify_s = time.perf_counter() - start
    start = time.perf_counter()
    manifest.verify(rows)
    verify_s = time.perf_counter() - start
    return {
        "rows": n,
        "validate_rows_per_s": round(n / validate_s),
        "certify_rows_per_s": round(n / certify_s),
        "verify_rows_per_s": round(n / verify_s),
    }


# --------------------------------------------------------------------------- #
# 6. Hybrid dispatch overhead
# --------------------------------------------------------------------------- #
def bench_hybrid_dispatch(quick: bool) -> Result:
    from datakern.deploy import ContainerTarget, LocalServerlessProvider, ProcessTarget, ServerlessTarget

    calls = 20 if quick else 100

    def timeit(fn: Callable[[], Any], k: int) -> list[float]:
        out = []
        for _ in range(k):
            t = time.perf_counter()
            fn()
            out.append(time.perf_counter() - t)
        return out

    local = timeit(lambda: bench_nodes.add(a=1, b=2), calls)
    provider = LocalServerlessProvider(allowed_modules=["bench_nodes"], cold_start_s=0.0)
    serverless = ServerlessTarget(provider)
    cold = timeit(lambda: serverless.run(bench_nodes.add, {"a": 1, "b": 2}), 1)
    warm = timeit(lambda: serverless.run(bench_nodes.add, {"a": 1, "b": 2}), calls)
    provider.shutdown()
    process = timeit(
        lambda: ProcessTarget(timeout_s=60).run(bench_nodes.add, {"a": 1, "b": 2}), max(3, calls // 10)
    )
    result: Result = {
        "baseline_in_process_call_us": us(statistics.median(local)),
        "serverless_emulator_warm_ms": ms(statistics.median(warm)),
        "serverless_emulator_first_call_ms": ms(cold[0]),
        "process_target_ms": ms(statistics.median(process)),
    }
    if os.environ.get("DATAKERN_SKIP_DOCKER") != "1" and ContainerTarget.available():
        container = timeit(lambda: ContainerTarget(timeout_s=120).run(bench_nodes.add, {"a": 1, "b": 2}), 3)
        result["container_target_ms"] = ms(statistics.median(container))
    return result


BENCHMARKS: dict[str, Callable[[bool], Result]] = {
    "telemetry_producer": bench_telemetry_producer,
    "telemetry_delivery": bench_telemetry_delivery,
    "pipeline_recovery": bench_pipeline_recovery,
    "state_versioning": bench_state_versioning,
    "validation": bench_validation,
    "hybrid_dispatch": bench_hybrid_dispatch,
}


def check(results: dict[str, Result]) -> list[str]:
    """Qualitative claims the documentation makes; CI fails if one stops holding."""
    problems = []
    if "telemetry_producer" in results:
        r = results["telemetry_producer"]
        if r["datakern"]["events_per_s"] <= r["baseline_sync_send"]["events_per_s"]:
            problems.append(
                "a slow consumer should not throttle ring-buffer emission like it throttles sends"
            )
    if "telemetry_delivery" in results:
        r = results["telemetry_delivery"]
        if r["datakern_websocket"]["p50_ms"] >= r["baseline_http_poll_100ms"]["p50_ms"]:
            problems.append("WebSocket push should beat 100 ms polling on median latency")
    if "pipeline_recovery" in results and results["pipeline_recovery"]["recovery_speedup"] < 2:
        problems.append("checkpointed recovery should be at least 2x faster than recomputing")
    if "state_versioning" in results and results["state_versioning"]["storage_ratio"] < 2:
        problems.append("content-addressed versions should use at least 2x less disk than full copies")
    return problems


def environment() -> dict[str, Any]:
    return {
        "datakern": dk.__version__,
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "platform": platform.platform(),
        "processor": platform.processor() or platform.machine(),
        "cpus": os.cpu_count(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--quick", action="store_true", help="small sizes (CI smoke test)")
    parser.add_argument("--check", action="store_true", help="fail if a documented claim does not hold")
    parser.add_argument("--only", action="append", choices=sorted(BENCHMARKS), help="run only these")
    parser.add_argument("--json", type=Path, help="write results (with environment) to this file")
    args = parser.parse_args(argv)
    results: dict[str, Result] = {}
    for name in args.only or list(BENCHMARKS):
        start = time.perf_counter()
        results[name] = BENCHMARKS[name](args.quick)
        print(f"## {name}  ({time.perf_counter() - start:.1f}s)")
        print(json.dumps(results[name], indent=2))
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(
            json.dumps({"environment": environment(), "quick": args.quick, "results": results}, indent=2)
        )
    if args.check:
        problems = check(results)
        for problem in problems:
            print(f"CHECK FAILED: {problem}", file=sys.stderr)
        return 1 if problems else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
