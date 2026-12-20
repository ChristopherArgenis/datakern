from __future__ import annotations

import os
import urllib.request

import hybrid_nodes as hn
import pytest

from datakern import DAG, Engine
from datakern.core.exceptions import (
    ComputeError,
    ComputeTimeoutError,
    NodeExecutionError,
    NotReferenceableError,
    PermissionDeniedError,
    RemoteExecutionError,
)
from datakern.deploy import (
    ComputeKind,
    ContainerTarget,
    HttpServerlessProvider,
    HybridExecutor,
    LocalServerlessProvider,
    ProcessTarget,
    ResourceProfile,
    ServerlessTarget,
    callable_ref,
    handle,
    route,
    serve_gateway,
)
from datakern.deploy.serverless import GATEWAY_AUDIENCE, build_request
from datakern.roles import Principal, Role, generate_secret, issue_token

pytestmark = pytest.mark.integration

ALLOW = ["hybrid_nodes"]
docker_only = pytest.mark.skipif(
    os.environ.get("DATAKERN_SKIP_DOCKER") == "1" or not ContainerTarget.available(),
    reason="docker daemon not available",
)


@pytest.mark.parametrize(
    ("profile", "expected"),
    [
        (ResourceProfile(gpu=True), ComputeKind.CONTAINER),
        (ResourceProfile(streaming=True), ComputeKind.CONTAINER),
        (ResourceProfile(expected_duration_s=3600), ComputeKind.CONTAINER),
        (ResourceProfile(latency_sensitive=True, invocations_per_hour=50_000), ComputeKind.CONTAINER),
        (ResourceProfile(), ComputeKind.SERVERLESS),
        (ResourceProfile(memory_mb=2048, invocations_per_hour=3), ComputeKind.SERVERLESS),
    ],
)
def test_decision_matrix(profile, expected):
    decision = route(profile)
    assert decision.kind is expected
    assert decision.reasons


# --------------------------------------------------------------------------- #
# Callable references
# --------------------------------------------------------------------------- #
def test_callable_ref_rejects_closures_and_lambdas():
    def inner():
        return 1

    with pytest.raises(NotReferenceableError):
        callable_ref(inner)
    with pytest.raises(NotReferenceableError):
        callable_ref(lambda: 1)
    ref = callable_ref(hn.add)
    assert (ref.module, ref.qualname) == ("hybrid_nodes", "add")


# --------------------------------------------------------------------------- #
# Process target (fresh interpreter, same directory protocol as containers)
# --------------------------------------------------------------------------- #
def test_process_target_runs_in_another_interpreter():
    target = ProcessTarget(timeout_s=60)
    outcome = target.run(hn.whoami, {})
    assert outcome.value["pid"] != os.getpid()
    assert outcome.placement["target"] == "process"
    assert target.run(hn.add, {"a": 2, "b": 3}).value == 5


def test_process_target_propagates_remote_errors():
    with pytest.raises(RemoteExecutionError) as info:
        ProcessTarget(timeout_s=60).run(hn.boom, {"message": "kaput"})
    assert info.value.remote_type == "ValueError"
    assert "kaput" in str(info.value)
    assert "Traceback" in (info.value.remote_traceback or "")


def test_process_target_timeout():
    with pytest.raises(ComputeTimeoutError):
        ProcessTarget(timeout_s=1).run(hn.sleepy, {"seconds": 10})


# --------------------------------------------------------------------------- #
# Containers (real docker)
# --------------------------------------------------------------------------- #
@docker_only
def test_container_target_is_hardened():
    target = ContainerTarget(timeout_s=120)
    assert target.run(hn.stats, {"values": [1.0, 2.0, 6.0]}).value == {"n": 3, "mean": 3.0, "max": 6.0}
    assert target.run(hn.try_network, {}).value.startswith("blocked")
    assert target.run(hn.try_write_root, {}).value.startswith("blocked")
    assert target.run(hn.whoami, {}).value["uid"] != 0


@docker_only
def test_container_remote_error():
    with pytest.raises(RemoteExecutionError, match="kaput"):
        ContainerTarget(timeout_s=120).run(hn.boom, {"message": "kaput"})


# --------------------------------------------------------------------------- #
# Serverless: protocol, emulator, gateway
# --------------------------------------------------------------------------- #
def test_handle_enforces_the_allowlist():
    request = build_request(hn.add, {"a": 1, "b": 2})
    assert handle(request, allowed_modules=ALLOW)["status"] == "ok"
    denied = handle(request, allowed_modules=["somethingelse"])
    assert denied["status"] == "error" and "allowlist" in denied["error"]


@pytest.mark.parametrize(
    "fn_ref",
    [
        {"module": "os", "qualname": "system"},
        {"module": "hybrid_nodes", "qualname": "_private"},
        {"module": "hybrid_nodes", "qualname": "os.system"},  # re-exported module attribute
        {"module": "hybrid_nodes", "qualname": "add.__globals__"},
        {"module": "", "qualname": "x"},
        "hybrid_nodes:add",
    ],
)
def test_handle_rejects_hostile_references(fn_ref):
    request = {"protocol": "datakern.invoke/1", "fn": fn_ref, "inputs": '{"command":"id"}'}
    # Even with "os" allowlisted, only functions *defined* in an allowed module may run.
    response = handle(
        request, allowed_modules=ALLOW if fn_ref == {"module": "os", "qualname": "system"} else [*ALLOW, "os"]
    )
    assert response["status"] == "error"


def test_handle_never_raises_on_garbage():
    for event in (
        None,
        {},
        {"protocol": "nope"},
        {
            "protocol": "datakern.invoke/1",
            "fn": {"module": "hybrid_nodes", "qualname": "add"},
            "inputs": "{not json",
        },
    ):
        assert handle(event, allowed_modules=ALLOW)["status"] == "error"  # type: ignore[arg-type]


def test_emulator_cold_starts_warm_pool_and_scale_to_zero():
    provider = LocalServerlessProvider(allowed_modules=ALLOW, cold_start_s=0.01, idle_timeout_s=0.2)
    target = ServerlessTarget(provider)
    first = target.run(hn.add, {"a": 1, "b": 1})
    second = target.run(hn.add, {"a": 2, "b": 2})
    assert (first.value, second.value) == (2, 4)
    assert first.placement["cold_start"] is True and second.placement["cold_start"] is False
    assert provider.active_instances() == 1
    import time

    time.sleep(0.3)
    assert provider.active_instances() == 0  # scaled to zero
    assert provider.metrics.cold_starts == 1 and provider.metrics.invocations == 2
    provider.shutdown()


def test_emulator_throttle_and_timeout():
    import threading

    provider = LocalServerlessProvider(
        allowed_modules=ALLOW, max_concurrency=1, on_throttle="error", timeout_s=0.5
    )
    target = ServerlessTarget(provider)
    blocker = threading.Thread(target=lambda: target.run(hn.sleepy, {"seconds": 0.3}))
    blocker.start()
    import time

    time.sleep(0.05)
    with pytest.raises(RemoteExecutionError, match="Throttled"):
        target.run(hn.add, {"a": 1, "b": 1})
    blocker.join()
    with pytest.raises(ComputeTimeoutError):
        target.run(hn.sleepy, {"seconds": 2})
    assert provider.metrics.throttles == 1 and provider.metrics.timeouts == 1
    provider.shutdown()


def test_serverless_refuses_pickle():
    with pytest.raises(ComputeError, match="json"):
        ServerlessTarget(LocalServerlessProvider(allowed_modules=ALLOW)).run(
            hn.add, {"a": 1, "b": 1}, "pickle"
        )


def test_gateway_authentication_and_authorization():
    secret = generate_secret()
    server = serve_gateway(secret=secret, allowed_modules=ALLOW)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        engineer = issue_token(Principal("eve", [Role.DATA_ENGINEER]), secret, audience=GATEWAY_AUDIENCE)
        ok = ServerlessTarget(HttpServerlessProvider(base, token=engineer)).run(hn.add, {"a": 20, "b": 22})
        assert ok.value == 42

        analyst = issue_token(Principal("ana", [Role.DATA_ANALYST]), secret, audience=GATEWAY_AUDIENCE)
        wrong_aud = issue_token(Principal("eve", [Role.DATA_ENGINEER]), secret, audience="datakern-telemetry")
        forged = issue_token(
            Principal("eve", [Role.DATA_ENGINEER]), generate_secret(), audience=GATEWAY_AUDIENCE
        )
        for token in (None, analyst, wrong_aud, forged):
            with pytest.raises(PermissionDeniedError):
                ServerlessTarget(HttpServerlessProvider(base, token=token)).run(hn.add, {"a": 1, "b": 1})

        # Oversized bodies are refused before being read.
        req = urllib.request.Request(
            f"{base}/invoke/x",
            data=b"{}",
            headers={"Authorization": f"Bearer {engineer}", "Content-Length": str(64 * 1024 * 1024)},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as info:
            urllib.request.urlopen(req, timeout=5)
        assert info.value.code == 413
    finally:
        server.shutdown()


# --------------------------------------------------------------------------- #
# Hybrid executor + engine
# --------------------------------------------------------------------------- #
def _remote_dag() -> DAG:
    dag = DAG("hybrid")

    @dag.node()
    def a() -> int:
        return 3

    @dag.node()
    def b() -> int:
        return 4

    @dag.node()
    def values() -> list[float]:
        return [1.0, 2.0, 3.0]

    # Remote nodes are plain module-level functions; arguments bind by dependency name.
    dag.add("sum_ab", hn.add, depends_on=["a", "b"], resources={"invocations_per_hour": 10})
    dag.add("profile", hn.stats, depends_on=["values"], resources={"target": "container"})
    return dag


def test_placement_rules():
    dag = _remote_dag()
    executor = HybridExecutor()
    assert executor.place(dag["a"])[0] == "local"
    assert executor.place(dag["profile"])[0] == "container"
    assert executor.place(dag["sum_ab"])[0] == "serverless"
    with pytest.raises(ComputeError):
        dag.add("weird", hn.add, resources={"target": "mainframe"})
        executor.place(dag["weird"])
    executor.shutdown()


def test_missing_target_fails_loudly():
    dag = DAG("gpu")

    @dag.node()
    def a() -> int:
        return 1

    dag.add("train", hn.add, depends_on=["a"], resources={"gpu": True})
    executor = HybridExecutor()
    with pytest.raises(NodeExecutionError, match="container target"):
        Engine(executor).run(dag)
    executor.shutdown()


def test_pipeline_runs_on_hybrid_targets(tmp_path):
    from datakern.telemetry import TelemetryStream

    provider = LocalServerlessProvider(allowed_modules=ALLOW)
    executor = HybridExecutor(container=ProcessTarget(timeout_s=60), serverless=ServerlessTarget(provider))
    stream = TelemetryStream("run")
    sub = stream.subscribe()
    engine = Engine.local(tmp_path, executor, telemetry=stream)

    # hn.add takes (a, b): give it a and b nodes.
    dag = _remote_dag()
    result = engine.run(dag)
    assert result.outputs["sum_ab"] == 7
    assert result.outputs["profile"]["mean"] == 2.0
    placements = {name: run.placement["target"] for name, run in result.record.nodes.items() if run.placement}
    assert placements["sum_ab"] == "serverless"
    assert placements["profile"] == "process"
    assert placements["a"] == "local"

    rerun = engine.run(dag)  # checkpoints work for remote nodes too
    assert {"sum_ab", "profile"} <= set(rerun.record.cached)
    assert provider.metrics.invocations == 1

    assert sub.poll()  # lifecycle events were emitted
    executor.shutdown()
    provider.shutdown()
