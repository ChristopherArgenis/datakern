"""WebSocket telemetry server (Bloque 3).

Interface is fixed now so pipelines can already emit into streams; the
asyncio/``websockets`` transport is implemented in Bloque 3.
"""

from __future__ import annotations

from datakern.telemetry.streaming import TelemetryStream


class TelemetryServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 8765) -> None:
        self.host = host
        self.port = port
        self.streams: dict[str, TelemetryStream] = {}

    def register(self, stream: TelemetryStream) -> None:
        if stream.name in self.streams:
            raise ValueError(f"stream {stream.name!r} already registered")
        self.streams[stream.name] = stream

    async def serve(self) -> None:  # pragma: no cover - Bloque 3
        try:
            import websockets  # noqa: F401
        except ImportError as exc:
            raise RuntimeError("install datakern[telemetry] to serve WebSockets") from exc
        raise NotImplementedError("WebSocket transport lands in Bloque 3 (2-24 Jan)")
