"""Telemetry chaos testing: back-pressure and abrupt client disconnects (full chaos suite: Bloque 4)."""

from __future__ import annotations

import threading
import time

import pytest

from datakern.telemetry import RingBuffer, TelemetryStream, decode_frame

pytestmark = pytest.mark.adversary


def test_dead_consumer_never_blocks_producer():
    stream = TelemetryStream("video", capacity=64)
    sub = stream.subscribe(0)
    for i in range(10_000):
        stream.emit(i.to_bytes(4, "big"))
    frames = sub.poll()
    assert len(frames) == 64
    assert sub.dropped == 10_000 - 64
    assert [decode_frame(f).seq for f in frames] == list(range(10_000 - 64, 10_000))


def test_concurrent_producers_keep_sequence_consistent():
    buf: RingBuffer[int] = RingBuffer(100_000)

    def produce() -> None:
        for _ in range(5_000):
            buf.push_with(lambda seq: seq)

    threads = [threading.Thread(target=produce) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    items, end, dropped = buf.read_since(0)
    assert end == 40_000 and dropped == 0
    assert items == list(range(40_000))


def test_forced_websocket_disconnects():
    """Clients vanishing mid-stream (abort, no close handshake) must not hurt the producer or the server."""
    import asyncio

    websockets = pytest.importorskip("websockets")
    from websockets.asyncio.client import connect

    from datakern.telemetry import TelemetryServer

    server = TelemetryServer(port=0, insecure_no_auth=True, poll_interval_s=0.002)
    stream = server.register(TelemetryStream("chaos", capacity=256))
    stop = threading.Event()
    emitted = [0]

    def producer() -> None:
        while not stop.is_set():
            stream.emit_event("tick", i=emitted[0])
            emitted[0] += 1
            if emitted[0] % 100 == 0:
                time.sleep(0.001)  # bursty producer; leaves the GIL to the server

    async def flaky_client(n: int) -> None:
        async with connect(f"{server.url}/streams/chaos", close_timeout=0.1) as ws:
            for _ in range(n):
                await ws.recv()
            ws.transport.abort()  # drop the TCP connection without a close frame

    async def scenario() -> None:
        for _round in range(5):
            await asyncio.gather(*(flaky_client(5 + i) for i in range(10)))
        # The server still serves a well-behaved client afterwards. (Its own close handshake can
        # wait behind a flood of unread frames, hence the short close_timeout.)
        async with connect(f"{server.url}/streams/chaos", close_timeout=0.5) as ws:
            assert '"subscribed"' in await asyncio.wait_for(ws.recv(), timeout=5)
            seen = [await asyncio.wait_for(ws.recv(), timeout=5) for _ in range(3)]
            assert any('"tick"' in m for m in seen)  # possibly after a "dropped" notice

    with server:
        thread = threading.Thread(target=producer)
        thread.start()
        started = time.perf_counter()
        try:
            asyncio.run(scenario())
        finally:
            stop.set()
            thread.join()
        assert emitted[0] > 1000  # producer kept running at full speed
        deadline = time.time() + 5
        while server._clients and time.time() < deadline:
            time.sleep(0.05)
        assert server._clients == 0  # no leaked connections
    assert time.perf_counter() - started < 15
    del websockets
