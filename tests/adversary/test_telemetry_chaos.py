"""Telemetry chaos (spec section 6): artificial latency, abrupt resets, truncated
streams and saturated buffers between the WebSocket server and its clients.

The producer (the "inference loop") must keep emitting at full speed whatever
the network does, the server must keep serving healthy clients, and what a
client receives must stay ordered and exactly accounted for (frames received +
frames reported dropped = frames emitted).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import socket
import threading
import time
from collections.abc import Iterator

import pytest

from datakern.telemetry import TelemetryServer, TelemetryStream

websockets = pytest.importorskip("websockets")
from websockets.asyncio.client import connect  # noqa: E402

pytestmark = pytest.mark.adversary


class ChaosProxy:
    """TCP proxy injecting latency, random resets and truncation, in its own thread."""

    def __init__(
        self,
        target_port: int,
        *,
        latency_s: float = 0.0,
        reset_probability: float = 0.0,
        truncate_after: int | None = None,
        seed: int = 0,
    ) -> None:
        self.target_port = target_port
        self.latency_s = latency_s
        self.reset_probability = reset_probability
        self.truncate_after = truncate_after
        self.rng = random.Random(seed)
        self.port = 0
        self.resets = 0
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    async def _pipe(self, reader, writer, downstream: bool) -> None:
        sent = 0
        try:
            while data := await reader.read(4096):
                if downstream:
                    if self.latency_s:
                        await asyncio.sleep(self.latency_s)
                    if self.reset_probability and self.rng.random() < self.reset_probability:
                        self.resets += 1
                        writer.transport.abort()
                        return
                    if self.truncate_after is not None and sent + len(data) > self.truncate_after:
                        writer.write(data[: self.truncate_after - sent])
                        await writer.drain()
                        writer.transport.abort()
                        return
                writer.write(data)
                sent += len(data)
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            writer.transport.abort()

    async def _client(self, c_reader, c_writer) -> None:
        try:
            s_reader, s_writer = await asyncio.open_connection("127.0.0.1", self.target_port)
        except OSError:
            c_writer.transport.abort()
            return
        await asyncio.gather(
            self._pipe(c_reader, s_writer, downstream=False),
            self._pipe(s_reader, c_writer, downstream=True),
        )

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)

        async def main() -> None:
            server = await asyncio.start_server(self._client, "127.0.0.1", 0)
            self.port = server.sockets[0].getsockname()[1]
            self._ready.set()
            async with server:
                await server.serve_forever()

        with contextlib.suppress(asyncio.CancelledError, RuntimeError):
            self._loop.run_until_complete(main())

    def __enter__(self) -> ChaosProxy:
        self._thread.start()
        self._ready.wait(5)
        return self

    def __exit__(self, *exc: object) -> None:
        for task in asyncio.all_tasks(self._loop):
            self._loop.call_soon_threadsafe(task.cancel)
        self._thread.join(5)


class Producer:
    """Emits events as fast as possible and records how long each emit took."""

    def __init__(self, stream: TelemetryStream, rate_hz: float | None = None) -> None:
        self.stream = stream
        self.rate_hz = rate_hz
        self.count = 0
        self.max_emit_s = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            start = time.perf_counter()
            self.stream.emit_event("prediction", i=self.count, score=0.5)
            self.max_emit_s = max(self.max_emit_s, time.perf_counter() - start)
            self.count += 1
            if self.rate_hz:  # paced like a real model emitting predictions
                if self.count % 50 == 0:
                    time.sleep(50 / self.rate_hz)
            elif self.count % 200 == 0:
                time.sleep(0.0005)

    def rate_over(self, seconds: float) -> float:
        before = self.count
        time.sleep(seconds)
        return (self.count - before) / seconds

    def __enter__(self) -> Producer:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join(5)


@contextlib.contextmanager
def telemetry(capacity: int = 512) -> Iterator[TelemetryServer]:
    server = TelemetryServer(port=0, insecure_no_auth=True, poll_interval_s=0.002, max_clients=256)
    server.register(TelemetryStream("live", capacity=capacity))
    with server:
        yield server


def _wait_until_quiescent(server: TelemetryServer, *, quiet_s: float = 0.5, timeout: float = 30) -> None:
    """Wait until the server stops sending: every client is caught up or blocked."""
    deadline = time.time() + timeout
    last = server.stats()["frames_sent"]
    quiet_since = time.time()
    while time.time() < deadline:
        time.sleep(0.05)
        sent = server.stats()["frames_sent"]
        if sent != last:
            last, quiet_since = sent, time.time()
        elif time.time() - quiet_since >= quiet_s:
            return
    raise AssertionError(f"server never became quiescent ({last} frames sent)")


def _wait_for_no_clients(server: TelemetryServer, timeout: float = 10) -> None:
    deadline = time.time() + timeout
    while server._clients and time.time() < deadline:
        time.sleep(0.05)
    assert server._clients == 0, f"{server._clients} handlers leaked"


def test_latency_keeps_order_and_exact_drop_accounting():
    with telemetry(capacity=256) as server, ChaosProxy(server.port, latency_s=0.02) as proxy:
        stream = server.streams["live"]
        received: list[int] = []
        dropped = 0

        async def client() -> int:
            nonlocal dropped
            async with connect(f"ws://127.0.0.1:{proxy.port}/streams/live", close_timeout=0.5) as ws:
                first = json.loads(await asyncio.wait_for(ws.recv(), 5))["seq"]
                for i in range(5000):
                    stream.emit_event("tick", i=i)
                last = stream.buffer.next_seq - 1
                while not received or received[-1] < last:
                    msg = json.loads(await asyncio.wait_for(ws.recv(), 10))
                    if msg["event"] == "dropped":
                        dropped += msg["count"]
                    else:
                        received.append(msg["seq"])
                return first

        first = asyncio.run(client())
        assert received == sorted(set(received)), "frames reordered or duplicated"
        assert len(received) + dropped == received[-1] - first + 1  # nothing vanishes silently
        assert dropped > 0  # 5000 events through a 256 slot buffer and a slow link
        _wait_for_no_clients(server)


def test_resets_and_truncation_never_slow_the_producer():
    with telemetry() as server, Producer(server.streams["live"]) as producer:
        baseline = producer.rate_over(0.5)
        with (
            ChaosProxy(server.port, reset_probability=0.05, seed=1) as resets,
            ChaosProxy(server.port, truncate_after=3000, seed=2) as truncator,
        ):

            async def victim(port: int) -> None:
                with contextlib.suppress(
                    websockets.exceptions.WebSocketException, OSError, asyncio.TimeoutError
                ):
                    async with connect(f"ws://127.0.0.1:{port}/streams/live", close_timeout=0.2) as ws:
                        for _ in range(200):
                            await asyncio.wait_for(ws.recv(), 2)

            async def storm() -> None:
                for _ in range(4):
                    await asyncio.gather(*(victim(p) for p in [resets.port] * 10 + [truncator.port] * 10))

            start = time.perf_counter()
            asyncio.run(storm())
            during_rate = producer.count / max(time.perf_counter() - start, 1e-9)
            assert resets.resets > 0
        during = producer.rate_over(0.5)
        # The producer only ever touches the ring buffer: network chaos must not stall it.
        assert producer.max_emit_s < 0.05, f"an emit blocked for {producer.max_emit_s * 1000:.1f} ms"
        assert during > 0.3 * baseline, (baseline, during, during_rate)
        _wait_for_no_clients(server)

        async def healthy() -> list[str]:
            async with connect(f"{server.url}/streams/live", close_timeout=0.5) as ws:
                return [json.loads(await asyncio.wait_for(ws.recv(), 5))["event"] for _ in range(3)]

        assert asyncio.run(healthy())[0] == "subscribed"


def test_saturated_clients_cannot_starve_others_or_the_producer():
    """Clients that connect and never read fill their TCP windows; nobody else may notice.

    The producer is paced like a real model (5k predictions/s): an unpaced
    pure-Python loop would just measure GIL contention.
    """
    with telemetry() as server, Producer(server.streams["live"], rate_hz=5000) as producer:
        stuck = []
        for _ in range(40):
            sock = socket.socket()
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)  # before connect: caps the window
            sock.connect(("127.0.0.1", server.port))
            sock.sendall(
                b"GET /streams/live HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
            )
            stuck.append(sock)  # never read again
        # Bounded send buffers fill up and every stuck handler blocks on backpressure:
        # wait for that state (no frames sent for a while) instead of guessing a delay.
        _wait_until_quiescent(server)

        async def healthy() -> float:
            async with connect(f"{server.url}/streams/live", close_timeout=0.5) as ws:
                await asyncio.wait_for(ws.recv(), 5)  # subscribed
                start = time.perf_counter()
                for _ in range(100):
                    await asyncio.wait_for(ws.recv(), 5)
                return time.perf_counter() - start  # delivery only, not the close handshake

        saturated = asyncio.run(healthy())
        assert server.stats()["frames_sent"] > 40 * 1000  # the stuck clients really were saturated
        for sock in stuck:
            sock.close()
        _wait_for_no_clients(server)
        alone = asyncio.run(healthy())  # same machine, same instrumentation, nobody stuck
        # 100 frames at 5k/s arrive in ~20 ms by construction; forty saturated peers may add
        # scheduling noise but must not turn delivery into a backlog.
        assert saturated < max(5 * alone, alone + 0.25), (saturated, alone)
        assert producer.max_emit_s < 0.05
