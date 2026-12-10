"""Wire formats for telemetry frames.

* Lifecycle events → JSON text frames.
* Numeric / binary payloads → compact binary frames with a fixed header
  (Protocol Buffers / FlatBuffers payloads can be carried inside the same frames).

Binary frame layout (big-endian)::

    magic "DK" | version u8 | kind u8 | seq u64 | timestamp_ns u64 | length u32 | payload
"""

from __future__ import annotations

import json
import struct
import time
from dataclasses import dataclass
from typing import Any

MAGIC = b"DK"
VERSION = 1
_HEADER = struct.Struct(">2sBBQQI")
HEADER_SIZE = _HEADER.size


@dataclass(frozen=True)
class Frame:
    kind: int
    seq: int
    timestamp_ns: int
    payload: bytes


def encode_frame(kind: int, seq: int, payload: bytes, *, timestamp_ns: int | None = None) -> bytes:
    if not 0 <= kind <= 255:
        raise ValueError("kind must fit in a byte")
    ts = time.time_ns() if timestamp_ns is None else timestamp_ns
    return _HEADER.pack(MAGIC, VERSION, kind, seq, ts, len(payload)) + payload


def decode_frame(data: bytes) -> Frame:
    if len(data) < HEADER_SIZE:
        raise ValueError("frame shorter than header")
    magic, version, kind, seq, ts, length = _HEADER.unpack_from(data)
    if magic != MAGIC or version != VERSION:
        raise ValueError("not a datakern telemetry frame")
    payload = data[HEADER_SIZE:]
    if len(payload) != length:
        raise ValueError(f"payload length {len(payload)} != declared {length}")
    return Frame(kind, seq, ts, payload)


def encode_event(event: str, **fields: Any) -> str:
    """JSON text frame for lifecycle events."""
    return json.dumps({"event": event, "ts_ns": time.time_ns(), **fields}, separators=(",", ":"), default=str)
