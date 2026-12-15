"""WebSocket telemetry server.

Each registered :class:`~datakern.telemetry.streaming.TelemetryStream` is
exposed at ``ws://host:port/streams/<name>``. The server runs its own asyncio
loop in a background thread and only *reads* ring buffers, so producers are
never slowed down by clients: a client that falls behind loses the oldest
frames and is told how many (``{"event": "dropped", "count": n}``).

Wire format sent to clients:

* event frames (kind 1) → WebSocket **text** messages: the event JSON plus ``seq``;
* every other frame → WebSocket **binary** messages, the raw datakern frame
  (see :mod:`datakern.telemetry.serializers`).

Authentication: a token from :func:`datakern.roles.tokens.issue_token` with
audience ``datakern-telemetry`` whose principal holds ``telemetry:read``.
It is sent as ``Authorization: Bearer <token>`` or, for browsers (which cannot
set headers on WebSockets), as the first message ``{"token": "..."}`` within
``auth_timeout_s``. Running without authentication requires the explicit
``insecure_no_auth=True`` flag.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
import threading
from collections import OrderedDict
from typing import Any

from datakern.core.exceptions import PermissionDeniedError
from datakern.telemetry.serializers import decode_frame
from datakern.telemetry.streaming import KIND_EVENT, TelemetryStream

logger = logging.getLogger("datakern.telemetry")

TELEMETRY_AUDIENCE = "datakern-telemetry"
_PATH_PREFIX = "/streams/"
# WebSocket close codes (4000-4999 are application-defined).
CLOSE_UNAUTHORIZED = 4401
CLOSE_FORBIDDEN = 4403
CLOSE_NOT_FOUND = 4404
CLOSE_OVERLOADED = 4429


class TelemetryServer:
    #: Frames a client may be sent before its handler yields to the others (fairness).
    FAIR_SHARE_FRAMES = 32

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8765,
        *,
        secret: bytes | None = None,
        policy: Any = None,
        insecure_no_auth: bool = False,
        poll_interval_s: float = 0.02,
        auth_timeout_s: float = 5.0,
        max_clients: int = 64,
        replay: bool = False,
        send_buffer_bytes: int | None = 256 * 1024,
    ) -> None:
        if secret is None and not insecure_no_auth:
            raise ValueError("pass secret=... (see roles.tokens) or insecure_no_auth=True explicitly")
        self.host = host
        self.port = port
        self.secret = secret
        self.policy = policy
        self.poll_interval_s = poll_interval_s
        self.auth_timeout_s = auth_timeout_s
        self.max_clients = max_clients
        #: Kernel send buffer per connection. Bounding it makes a client that stops
        #: reading exert backpressure after ~this many bytes instead of the OS
        #: maximum (often 4 MiB), so stalled clients quickly stop costing CPU.
        self.send_buffer_bytes = send_buffer_bytes
        #: When True, new clients first receive whatever is still in the buffer.
        self.replay = replay
        self.streams: dict[str, TelemetryStream] = {}
        self._clients = 0
        self._frames_sent = 0
        self._frames_dropped = 0
        # Wire-format cache shared by every client of a stream: each frame is
        # decoded / re-encoded once, not once per client (fan-out cost).
        self._wire: dict[str, OrderedDict[int, str | bytes]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._stop: asyncio.Event | None = None
        self._ready = threading.Event()
        self._startup_error: BaseException | None = None

    # ------------------------------------------------------------------ #
    def register(self, stream: TelemetryStream) -> TelemetryStream:
        if stream.name in self.streams:
            raise ValueError(f"stream {stream.name!r} already registered")
        self.streams[stream.name] = stream
        self._wire[stream.name] = OrderedDict()
        return stream

    def stats(self) -> dict[str, int]:
        """Connected clients and cumulative frames sent / dropped across all clients.

        ``frames_sent`` stops growing when every client is either caught up or
        blocked on backpressure, which makes this the signal to monitor (or to
        wait on in tests) instead of guessing with timers.
        """
        return {
            "clients": self._clients,
            "frames_sent": self._frames_sent,
            "frames_dropped": self._frames_dropped,
        }

    @property
    def url(self) -> str:
        return f"ws://{self.host}:{self.port}"

    # ------------------------------------------------------------------ #
    def _authorize(self, token: str | None) -> None:
        if self.secret is None:
            return
        from datakern.roles.rbac import Permission, Policy
        from datakern.roles.tokens import InvalidTokenError, verify_token

        if not token:
            raise InvalidTokenError("missing token")
        principal = verify_token(token, self.secret, audience=TELEMETRY_AUDIENCE)
        (self.policy or Policy.default()).check(principal, Permission.TELEMETRY_READ)

    async def _authenticate(self, ws: Any) -> None:
        header = ws.request.headers.get("Authorization", "")
        token: str | None = header.removeprefix("Bearer ").strip() or None
        if token is None and self.secret is not None:
            try:
                first = await asyncio.wait_for(ws.recv(), timeout=self.auth_timeout_s)
                message = json.loads(first)
                token = message.get("token") if isinstance(message, dict) else None
            except (asyncio.TimeoutError, ValueError, TypeError):
                token = None
        self._authorize(token if isinstance(token, str) else None)

    async def _handler(self, ws: Any) -> None:
        from datakern.roles.tokens import InvalidTokenError

        path = ws.request.path.split("?", 1)[0]
        name = path[len(_PATH_PREFIX) :] if path.startswith(_PATH_PREFIX) else None
        try:
            await self._authenticate(ws)
        except InvalidTokenError:
            await ws.close(CLOSE_UNAUTHORIZED, "invalid or missing token")
            return
        except PermissionDeniedError:
            await ws.close(CLOSE_FORBIDDEN, "telemetry:read required")
            return
        stream = self.streams.get(name or "")
        if stream is None:
            await ws.close(CLOSE_NOT_FOUND, "unknown stream")
            return
        if self._clients >= self.max_clients:
            await ws.close(CLOSE_OVERLOADED, "too many clients")
            return
        self._clients += 1
        try:
            sock = ws.transport.get_extra_info("socket")
            if self.send_buffer_bytes and sock is not None:
                with contextlib.suppress(OSError):
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, self.send_buffer_bytes)
            await self._pump(ws, stream)
        finally:
            self._clients -= 1

    def _to_wire(self, stream: TelemetryStream, raw: bytes) -> str | bytes:
        """Client message for a raw frame, computed once per frame (event loop thread only)."""
        cache = self._wire[stream.name]
        frame = decode_frame(raw)
        cached = cache.get(frame.seq)
        if cached is not None:
            return cached
        message: str | bytes
        if frame.kind == KIND_EVENT:
            event = json.loads(frame.payload)
            event["seq"] = frame.seq
            message = json.dumps(event, separators=(",", ":"))
        else:
            message = raw
        cache[frame.seq] = message
        while len(cache) > 2 * stream.buffer.capacity:
            cache.popitem(last=False)
        return message

    async def _pump(self, ws: Any, stream: TelemetryStream) -> None:
        import websockets
        from websockets.protocol import State

        start = stream.buffer.next_seq - stream.buffer.capacity if self.replay else None
        sub = stream.subscribe(max(start, 0) if start is not None else None)
        await ws.send(json.dumps({"event": "subscribed", "stream": stream.name, "seq": sub.seq}))
        reported_drops = 0
        assert self._stop is not None
        try:
            while not self._stop.is_set() and ws.state is State.OPEN:
                frames = sub.poll()
                if sub.dropped > reported_drops:
                    self._frames_dropped += sub.dropped - reported_drops
                    await ws.send(json.dumps({"event": "dropped", "count": sub.dropped - reported_drops}))
                    reported_drops = sub.dropped
                for i, raw in enumerate(frames, 1):
                    await ws.send(self._to_wire(stream, raw))
                    self._frames_sent += 1
                    if i % self.FAIR_SHARE_FRAMES == 0:
                        # ``send`` does not yield while the socket accepts data, so a
                        # client with a large backlog would otherwise monopolise the loop.
                        await asyncio.sleep(0)
                if not frames:
                    await asyncio.sleep(self.poll_interval_s)
        except websockets.ConnectionClosed:
            return

    # ------------------------------------------------------------------ #
    async def serve(self) -> None:
        """Serve until :meth:`stop` is called (run inside your own event loop)."""
        try:
            from websockets.asyncio.server import serve
        except ImportError as exc:
            raise RuntimeError("install datakern[telemetry] to serve WebSockets") from exc
        self._stop = asyncio.Event()
        self._loop = asyncio.get_running_loop()
        async with serve(self._handler, self.host, self.port, max_size=64 * 1024) as server:
            sockets = list(server.sockets)
            if sockets:
                self.port = sockets[0].getsockname()[1]
            self._ready.set()
            await self._stop.wait()

    def start(self, timeout_s: float = 10.0) -> TelemetryServer:
        """Start serving in a daemon thread; ``port=0`` picks a free port (see :attr:`url`)."""
        if self._thread is not None:
            raise RuntimeError("server already started")

        def run() -> None:
            try:
                asyncio.run(self.serve())
            except BaseException as exc:  # pragma: no cover - surfaced through start()
                self._startup_error = exc
                self._ready.set()

        self._thread = threading.Thread(target=run, name="datakern-telemetry", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout_s):
            raise RuntimeError("telemetry server did not start in time")
        if self._startup_error is not None:
            raise RuntimeError(f"telemetry server failed: {self._startup_error}") from self._startup_error
        return self

    def stop(self, timeout_s: float = 10.0) -> None:
        if self._loop is not None and self._stop is not None:
            self._loop.call_soon_threadsafe(self._stop.set)
        if self._thread is not None:
            self._thread.join(timeout_s)
            self._thread = None

    def __enter__(self) -> TelemetryServer:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()
