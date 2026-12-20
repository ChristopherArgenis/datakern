"""datakern functional prototype (Bloque 3): every subsystem working together.

1. A Data Engineer certifies a first batch on ``main`` (ingestion is a
   deployment it is allowed to make) and a new batch on the ``dev`` branch.
2. A hybrid pipeline runs: local loading, serverless feature engineering,
   containerised training (Docker when available, an isolated process
   otherwise), with checkpoints and lineage.
3. Every lifecycle event streams live over an authenticated WebSocket.
4. A scientist trying to promote to the protected ``main`` branch is refused;
   the Platform Admin promotes ``dev`` (fast-forward, manifests verified); an
   analyst publishes a report view (``deploy:reporting``). Every authorization
   decision lands in the hash-chained audit log.

Run it::

    PYTHONPATH=src python examples/prototype.py [workdir]
"""

from __future__ import annotations

import asyncio
import json
import random
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import retention_nodes

import datakern as dk
from datakern.deploy import (
    ContainerTarget,
    HybridExecutor,
    LocalServerlessProvider,
    ProcessTarget,
    ServerlessTarget,
)
from datakern.roles import generate_secret, issue_token
from datakern.telemetry import TELEMETRY_AUDIENCE, TelemetryServer, TelemetryStream

ENGINEER = dk.Principal("ada", [dk.Role.DATA_ENGINEER])
ANALYST = dk.Principal("bob", [dk.Role.DATA_ANALYST])
SCIENTIST = dk.Principal("cy", [dk.Role.DATA_SCIENTIST])
ADMIN = dk.Principal("root", [dk.Role.PLATFORM_ADMIN])


def synthetic_users(n: int = 200, seed: int = 7) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        sessions = rng.choice([0, 0, 1, 2, 3, 5, 8, 13, 21])
        churn = max(0.0, min(1.0, 0.9 - 0.06 * sessions + rng.uniform(-0.1, 0.1)))
        rows.append({"user_id": f"u{i:04d}", "session_count": sessions, "churn_probability": round(churn, 3)})
    return rows


def build_pipeline(repo: dk.Repository) -> dk.DAG:
    dag = dk.DAG("retention")

    @dag.node(volatile=True)  # reads mutable repository state: always re-read
    def load() -> list[dict[str, Any]]:
        return repo.read("users")

    dag.add("features", retention_nodes.engagement_features, depends_on=["load"],
            resources={"invocations_per_hour": 120})  # fmt: skip  # -> serverless
    dag.add("model", retention_nodes.fit_churn_model, depends_on=["features"],
            resources={"expected_duration_s": 1800})  # fmt: skip  # -> container

    @dag.node(depends_on=["model"])
    def report(model: dict[str, Any]) -> str:
        rates = ", ".join(f"{k}={v:.0%}" for k, v in model["churn_rate"].items())
        return f"churn by bucket ({model['n']} users): {rates}"

    return dag


def _watch(url: str, token: str, runs: int, events: list[dict[str, Any]], ready: threading.Event) -> None:
    """A telemetry client (what a dashboard would do): collect events until ``runs`` runs finished."""
    from websockets.asyncio.client import connect

    async def run() -> None:
        headers = {"Authorization": f"Bearer {token}"}
        async with connect(f"{url}/streams/pipeline", additional_headers=headers) as ws:
            json.loads(await ws.recv())  # {"event": "subscribed", ...}
            ready.set()
            while sum(e["event"] == "run_finished" for e in events) < runs:
                events.append(json.loads(await asyncio.wait_for(ws.recv(), timeout=120)))

    asyncio.run(run())


def main(
    workdir: str | None = None, *, use_docker: bool | None = None, verbose: bool = True
) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    root = Path(workdir or tempfile.mkdtemp(prefix="datakern-proto-"))
    repo = dk.Repository.init(root)
    say(f"repository: {root}")

    # 1. Certified ingestion on a development branch -------------------------
    engineer = dk.DataEngineerWorkspace(repo, ENGINEER)
    contract = engineer.define_contract(
        "cnt_users", "1.0.0",
        [
            {"name": "user_id", "type": "string", "unique": True, "pattern": r"u\d{4}"},
            {"name": "session_count", "type": "int64", "min": 0},
            {"name": "churn_probability", "type": "float64", "min": 0, "max": 1},
        ],
        dataset_name="users",
    )  # fmt: skip
    users = synthetic_users()
    first_batch = engineer.ingest("users", users[:150], contract, upstream_sources=["crm.users"])
    say(f"main: ingested 150 users -> {first_batch.commit.id[:12]}")
    engineer.branch("dev", checkout=True)
    ingest = engineer.ingest("users", users, contract, upstream_sources=["crm.users"])
    say(f"dev:  ingested 200 users -> {ingest.commit.id[:12]} (manifest {ingest.manifest.digest[:12]})")

    # 2 + 3. Hybrid execution with live telemetry ------------------------------
    secret = generate_secret()
    server = TelemetryServer(port=0, secret=secret)
    stream = server.register(TelemetryStream("pipeline"))
    docker = ContainerTarget.available() if use_docker is None else use_docker
    container = ContainerTarget(timeout_s=300) if docker else ProcessTarget(timeout_s=300)
    provider = LocalServerlessProvider(allowed_modules=["retention_nodes"], cold_start_s=0.05)
    executor = HybridExecutor(container=container, serverless=ServerlessTarget(provider))
    events: list[dict[str, Any]] = []
    with server:
        ready = threading.Event()
        token = issue_token(ANALYST, secret, audience=TELEMETRY_AUDIENCE, ttl_s=600)
        watcher = threading.Thread(target=_watch, args=(server.url, token, 2, events, ready), daemon=True)
        watcher.start()
        ready.wait(10)
        try:
            engine = repo.engine(executor, telemetry=stream)
            dag = build_pipeline(repo)
            first = engine.run(dag, metadata={"branch": "dev"})
            second = engine.run(dag, metadata={"branch": "dev"})  # checkpoints: nothing recomputed remotely
        finally:
            watcher.join(30)
            executor.shutdown()
            provider.shutdown()
    placements = {name: run.placement["target"] for name, run in first.record.nodes.items() if run.placement}
    say(first.outputs["report"])
    say(f"placement: {placements}")
    say(f"second run cached: {sorted(second.record.cached)}")
    say(f"telemetry events received over WebSocket: {len(events)}")

    # 4. Governance: protected main, promotion, audit ------------------------------
    intruder = dk.PlatformAdminWorkspace(repo, SCIENTIST)  # wrong role for this workspace
    try:
        intruder.promote("dev", "main")
        denied = False
    except dk.PermissionDeniedError as exc:
        denied = True
        say(f"scientist promoting to main refused: {exc}")
    admin = dk.PlatformAdminWorkspace(repo, ADMIN)
    promoted = admin.promote("dev", "main", require_manifests=True, reason="retention v1")
    say(f"admin promoted dev -> main at {promoted[:12]} (fast-forward, manifests verified)")

    analyst = dk.DataAnalystWorkspace(repo, ANALYST)
    analyst.checkout("main")
    view = analyst.derive_view("users", group_by=["session_count"],
                               aggregations={"users": ("user_id", "count")})  # fmt: skip
    published = analyst.publish_view("users_by_sessions", view, source="users")  # deploy:reporting
    say(f"analyst published report view on main -> {published.id[:12]}")
    audit = admin.audit_log(verify=True)
    say(f"audit log: {len(audit)} entries, hash chain verified")

    return {
        "root": str(root),
        "report": first.outputs["report"],
        "model": first.outputs["model"],
        "placements": placements,
        "cached_on_rerun": sorted(second.record.cached),
        "serverless_invocations": provider.metrics.invocations,
        "events": [e["event"] for e in events],
        "unauthorized_promotion_denied": denied,
        "promoted": promoted,
        "main": published.id,
        "audit_entries": len(audit),
    }


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
