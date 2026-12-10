from __future__ import annotations

import asyncio
import json
import struct

import pytest

from datakern import DAG, Engine
from datakern.roles import Principal, Role, generate_secret, issue_token
from datakern.telemetry import TELEMETRY_AUDIENCE, TelemetryServer, TelemetryStream, decode_frame

websockets = pytest.importorskip("websockets")
from websockets.asyncio.client import connect  # noqa: E402

pytestmark = pytest.mark.integration

SECRET = generate_secret()


def _token(role: Role = Role.DATA_ANALYST, audience: str = TELEMETRY_AUDIENCE) -> str:
    return issue_token(Principal("ana", [role]), SECRET, audience=audience)


@pytest.fixture
def server():
    srv = TelemetryServer(port=0, secret=SECRET, poll_interval_s=0.005)
    srv.register(TelemetryStream("pipeline", capacity=64))
    srv.start()
    yield srv
    srv.stop()


async def _recv_json(ws):
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=5))


def test_server_registers_streams():
    server = TelemetryServer(insecure_no_auth=True)
    server.register(TelemetryStream("audio"))
    with pytest.raises(ValueError):
        server.register(TelemetryStream("audio"))


def test_auth_is_mandatory_unless_explicitly_disabled():
    with pytest.raises(ValueError):
        TelemetryServer()


def test_end_to_end_websocket_stream(server):
    stream = server.streams["pipeline"]

    async def scenario():
        headers = {"Authorization": f"Bearer {_token()}"}
        async with connect(f"{server.url}/streams/pipeline", additional_headers=headers) as ws:
            hello = await _recv_json(ws)
            assert hello["event"] == "subscribed"
            stream.emit_event("node_finished", node="clean", duration_s=0.1)
            stream.emit(struct.pack(">3f", 0.1, 0.2, 0.3), kind=7)
            event = await _recv_json(ws)
            assert (event["event"], event["node"], event["seq"]) == ("node_finished", "clean", 0)
            frame = decode_frame(await asyncio.wait_for(ws.recv(), timeout=5))
            assert frame.kind == 7 and frame.seq == 1
            assert struct.unpack(">3f", frame.payload)[2] == pytest.approx(0.3)

    asyncio.run(scenario())


def test_browser_style_first_message_auth(server):
    async def scenario():
        async with connect(f"{server.url}/streams/pipeline") as ws:
            await ws.send(json.dumps({"token": _token()}))
            assert (await _recv_json(ws))["event"] == "subscribed"

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("token", "code"),
    [
        ("garbage", 4401),
        (_token(audience="datakern-serverless"), 4401),  # token minted for another service
        (
            issue_token(Principal("x", [Role.DATA_ANALYST]), generate_secret(), audience=TELEMETRY_AUDIENCE),
            4401,
        ),
    ],
)
def test_rejects_bad_tokens(server, token, code):
    async def scenario():
        headers = {"Authorization": f"Bearer {token}"}
        async with connect(f"{server.url}/streams/pipeline", additional_headers=headers) as ws:
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), timeout=5)
            assert ws.close_code == code

    asyncio.run(scenario())


def test_forbidden_without_telemetry_permission(server):
    from datakern.roles import Policy

    server.policy = Policy.from_dict({"roles": {"data_analyst": ["schema:read"]}})

    async def scenario():
        headers = {"Authorization": f"Bearer {_token()}"}
        async with connect(f"{server.url}/streams/pipeline", additional_headers=headers) as ws:
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), timeout=5)
            assert ws.close_code == 4403

    asyncio.run(scenario())


def test_unknown_stream(server):
    async def scenario():
        headers = {"Authorization": f"Bearer {_token()}"}
        async with connect(f"{server.url}/streams/nope", additional_headers=headers) as ws:
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), timeout=5)
            assert ws.close_code == 4404

    asyncio.run(scenario())


def test_slow_client_gets_drop_notice_and_producer_never_blocks(server):
    stream = server.streams["pipeline"]

    async def scenario():
        headers = {"Authorization": f"Bearer {_token()}"}
        server.poll_interval_s = 0.2  # consumer slower than producer
        async with connect(f"{server.url}/streams/pipeline", additional_headers=headers) as ws:
            await _recv_json(ws)
            await asyncio.sleep(0.25)
            for i in range(1000):  # 1000 >> capacity 64; must return immediately
                stream.emit_event("tick", i=i)
            seen = []
            for _ in range(70):
                msg = await _recv_json(ws)
                seen.append(msg)
                if msg["event"] == "tick" and msg["i"] == 999:
                    break
            drops = [m for m in seen if m["event"] == "dropped"]
            assert drops and drops[0]["count"] >= 1000 - 64
            assert seen[-1]["i"] == 999

    asyncio.run(scenario())


def test_engine_lifecycle_events_reach_clients(server):
    stream = server.streams["pipeline"]
    dag = DAG("tele")

    @dag.node()
    def a() -> int:
        return 1

    @dag.node(depends_on=["a"])
    def b(a: int) -> int:
        return a + 1

    async def scenario():
        headers = {"Authorization": f"Bearer {_token()}"}
        async with connect(f"{server.url}/streams/pipeline", additional_headers=headers) as ws:
            await _recv_json(ws)
            result = await asyncio.to_thread(Engine(telemetry=stream).run, dag)
            assert result.outputs["b"] == 2
            events = []
            while not events or events[-1]["event"] != "run_finished":
                events.append(await _recv_json(ws))
            names = [e["event"] for e in events]
            assert names[0] == "run_started" and names.count("node_finished") == 2
            assert events[-1]["status"] == "succeeded"
            assert {e["execution_id"] for e in events} == {result.execution_id}

    asyncio.run(scenario())
