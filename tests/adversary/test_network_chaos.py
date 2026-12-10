"""Telemetry chaos testing (Bloque 4). Ring-buffer back-pressure is checked now."""

from __future__ import annotations

import threading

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


@pytest.mark.skip(reason="WebSocket transport is delivered in Bloque 3; chaos suite in Bloque 4")
def test_forced_websocket_disconnects():  # pragma: no cover
    ...
