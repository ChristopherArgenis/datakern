"""Non-blocking telemetry emission.

The inference loop calls :meth:`TelemetryStream.emit`, which only pushes into
a :class:`~datakern.telemetry.ring_buffer.RingBuffer`; transport happens on a
separate consumer (the WebSocket server), so a slow or dead client can never
stall computation.
"""

from __future__ import annotations

from typing import Any

from datakern.telemetry.ring_buffer import RingBuffer
from datakern.telemetry.serializers import encode_frame


class TelemetryStream:
    def __init__(self, name: str, *, capacity: int = 4096) -> None:
        self.name = name
        self.buffer: RingBuffer[bytes] = RingBuffer(capacity)

    def emit(self, payload: bytes, *, kind: int = 0) -> int:
        """Record a binary payload; returns its sequence number. Never blocks on I/O."""
        return self.buffer.push_with(lambda seq: encode_frame(kind, seq, payload))

    def subscribe(self, from_seq: int | None = None) -> Subscription:
        return Subscription(self, self.buffer.next_seq if from_seq is None else from_seq)


class Subscription:
    def __init__(self, stream: TelemetryStream, seq: int) -> None:
        self.stream = stream
        self.seq = seq
        self.dropped = 0

    def poll(self) -> list[bytes]:
        items, self.seq, dropped = self.stream.buffer.read_since(self.seq)
        self.dropped += dropped
        return items

    def stats(self) -> dict[str, Any]:
        return {"stream": self.stream.name, "seq": self.seq, "dropped": self.dropped}
