"""Stateless / ephemeral compute: serverless functions (FaaS).

Wire protocol ``datakern.invoke/1`` (JSON only: serverless payloads cross a
network boundary, so pickle is never accepted)::

    request  {"protocol": "datakern.invoke/1", "fn": {"module", "qualname"},
              "inputs": "<canonical JSON of the keyword arguments>", "request_id": "..."}
    response {"status": "ok"|"error", "output": "<canonical JSON>", "duration_s": ...,
              "error_type", "error", "request_id"}

Pieces:

* :func:`handle` - the function body to deploy (``lambda_handler`` adapts it
  to AWS Lambda). It only runs functions from the module allowlist.
* :class:`LocalServerlessProvider` - in-process emulator with cold starts,
  warm instances, concurrency limits, timeouts and scale-to-zero.
* :class:`HttpServerlessProvider` - calls any HTTP gateway speaking the
  protocol (e.g. :func:`serve_gateway`, a function URL, Knative, OpenFaaS).
* :func:`serve_gateway` - a token-authenticated HTTP gateway.
* :class:`ServerlessTarget` - what the hybrid executor submits nodes to.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Protocol

from datakern._canonical import canonical_json, denormalize
from datakern.core.exceptions import (
    ComputeError,
    ComputeTimeoutError,
    PermissionDeniedError,
    RemoteExecutionError,
)
from datakern.deploy.container import TaskOutcome
from datakern.deploy.worker import allowed_modules_from_env, callable_ref, resolve_ref

PROTOCOL = "datakern.invoke/1"
MAX_REQUEST_BYTES = 16 * 1024 * 1024
GATEWAY_AUDIENCE = "datakern-serverless"


def build_request(fn: Callable[..., Any], kwargs: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "protocol": PROTOCOL,
        "fn": callable_ref(fn).to_dict(),
        "inputs": canonical_json(dict(kwargs)),
        "request_id": secrets.token_hex(8),
    }


def handle(event: Mapping[str, Any], *, allowed_modules: Sequence[str] | None = None) -> dict[str, Any]:
    """Execute one invocation. Never raises: errors are returned in the response."""
    request_id = event.get("request_id") if isinstance(event, Mapping) else None
    allowed = list(allowed_modules) if allowed_modules is not None else allowed_modules_from_env()
    try:
        if not isinstance(event, Mapping) or event.get("protocol") != PROTOCOL:
            raise ComputeError("unsupported protocol")
        fn = resolve_ref(event.get("fn"), allowed)  # type: ignore[arg-type]
        kwargs = denormalize(json.loads(event["inputs"]))
        if not isinstance(kwargs, dict):
            raise ComputeError("inputs must be a JSON object")
    except Exception as exc:
        return {"status": "error", "stage": "load", "error_type": type(exc).__name__, "error": str(exc),
                "request_id": request_id}  # fmt: skip
    started = time.perf_counter()
    try:
        output = canonical_json(fn(**kwargs))
    except Exception as exc:
        return {"status": "error", "stage": "run", "error_type": type(exc).__name__, "error": str(exc),
                "duration_s": time.perf_counter() - started, "request_id": request_id}  # fmt: skip
    return {
        "status": "ok",
        "output": output,
        "duration_s": time.perf_counter() - started,
        "request_id": request_id,
    }


def lambda_handler(event: Mapping[str, Any], context: Any = None) -> dict[str, Any]:
    """AWS Lambda entry point (allowlist from ``DATAKERN_ALLOWED_MODULES``)."""
    return handle(event)


# --------------------------------------------------------------------------- #
# Providers
# --------------------------------------------------------------------------- #
class ServerlessProvider(Protocol):
    def invoke(self, function_name: str, request: dict[str, Any]) -> dict[str, Any]: ...


@dataclass
class _Instance:
    last_used: float


@dataclass
class ProviderMetrics:
    invocations: int = 0
    cold_starts: int = 0
    throttles: int = 0
    timeouts: int = 0
    peak_concurrency: int = 0
    per_function: dict[str, int] = field(default_factory=dict)


class LocalServerlessProvider:
    """In-process FaaS emulator.

    * A call reuses an idle warm instance or pays ``cold_start_s`` to start one.
    * Instances idle longer than ``idle_timeout_s`` are reclaimed (scale to zero).
    * At most ``max_concurrency`` calls run at once; beyond that calls wait
      (``on_throttle="wait"``) or fail immediately (``"error"``).
    * A call running longer than ``timeout_s`` fails with
      :class:`ComputeTimeoutError` (its thread is abandoned, as a FaaS
      platform would kill it).
    """

    def __init__(
        self,
        *,
        allowed_modules: Sequence[str] = (),
        max_concurrency: int = 10,
        cold_start_s: float = 0.0,
        idle_timeout_s: float = 300.0,
        timeout_s: float = 30.0,
        on_throttle: str = "wait",
    ) -> None:
        if on_throttle not in ("wait", "error"):
            raise ValueError("on_throttle must be 'wait' or 'error'")
        self.allowed_modules = list(allowed_modules)
        self.max_concurrency = max_concurrency
        self.cold_start_s = cold_start_s
        self.idle_timeout_s = idle_timeout_s
        self.timeout_s = timeout_s
        self.on_throttle = on_throttle
        self.metrics = ProviderMetrics()
        self._slots = threading.BoundedSemaphore(max_concurrency)
        self._lock = threading.Lock()
        self._idle: dict[str, list[_Instance]] = {}
        self._running = 0
        self._pool = ThreadPoolExecutor(max_workers=max_concurrency * 2, thread_name_prefix="faas")

    def active_instances(self, function_name: str | None = None) -> int:
        with self._lock:
            self._reap(time.monotonic())
            if function_name is not None:
                return len(self._idle.get(function_name, []))
            return sum(len(v) for v in self._idle.values())

    def _reap(self, now: float) -> None:
        for name, instances in self._idle.items():
            self._idle[name] = [i for i in instances if now - i.last_used <= self.idle_timeout_s]

    def invoke(self, function_name: str, request: dict[str, Any]) -> dict[str, Any]:
        if not self._slots.acquire(blocking=self.on_throttle == "wait"):
            with self._lock:
                self.metrics.throttles += 1
            return {"status": "error", "error_type": "Throttled", "error": "concurrency limit reached",
                    "request_id": request.get("request_id")}  # fmt: skip
        try:
            with self._lock:
                now = time.monotonic()
                self._reap(now)
                pool = self._idle.setdefault(function_name, [])
                cold = not pool
                instance = _Instance(now) if cold else pool.pop()
                self.metrics.invocations += 1
                self.metrics.per_function[function_name] = self.metrics.per_function.get(function_name, 0) + 1
                self.metrics.cold_starts += int(cold)
                self._running += 1
                self.metrics.peak_concurrency = max(self.metrics.peak_concurrency, self._running)
            if cold and self.cold_start_s:
                time.sleep(self.cold_start_s)
            future = self._pool.submit(handle, request, allowed_modules=self.allowed_modules)
            try:
                response = future.result(timeout=self.timeout_s)
            except FutureTimeout:
                with self._lock:
                    self.metrics.timeouts += 1
                raise ComputeTimeoutError(f"{function_name} exceeded {self.timeout_s}s") from None
            response["cold_start"] = cold
            with self._lock:
                instance.last_used = time.monotonic()
                self._idle.setdefault(function_name, []).append(instance)
            return response
        finally:
            with self._lock:
                self._running -= 1
            self._slots.release()

    def shutdown(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


class HttpServerlessProvider:
    """POSTs invocations to ``{base_url}/invoke/{function_name}``."""

    def __init__(self, base_url: str, *, token: str | None = None, timeout_s: float = 60.0) -> None:
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must be http(s)")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout_s = timeout_s

    def invoke(self, function_name: str, request: dict[str, Any]) -> dict[str, Any]:
        body = json.dumps(request).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(
            f"{self.base_url}/invoke/{function_name}", data=body, headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                data: dict[str, Any] = json.loads(resp.read())
                return data
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403):
                raise PermissionDeniedError(f"gateway refused the call: HTTP {exc.code}") from None
            raise ComputeError(f"gateway error: HTTP {exc.code}") from None
        except TimeoutError:
            raise ComputeTimeoutError(f"{function_name} exceeded {self.timeout_s}s") from None
        except urllib.error.URLError as exc:
            raise ComputeError(f"gateway unreachable: {exc.reason}") from None


# --------------------------------------------------------------------------- #
# Gateway
# --------------------------------------------------------------------------- #
def serve_gateway(
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    secret: bytes,
    allowed_modules: Sequence[str],
    policy: Any = None,
) -> ThreadingHTTPServer:
    """Start a token-authenticated HTTP gateway in a background thread.

    Callers need a token (audience ``datakern-serverless``) whose principal
    holds ``compute:serverless``. Returns the server; ``server.server_address``
    gives the bound port and ``server.shutdown()`` stops it.
    """
    from datakern.roles.rbac import Permission, Policy
    from datakern.roles.tokens import InvalidTokenError, verify_token

    active_policy = policy or Policy.default()
    allowed = list(allowed_modules)

    class Handler(BaseHTTPRequestHandler):
        server_version = "datakern-gateway"

        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _reply(self, code: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            if not self.path.startswith("/invoke/"):
                self._reply(404, {"error": "not found"})
                return
            auth = self.headers.get("Authorization", "")
            try:
                principal = verify_token(
                    auth.removeprefix("Bearer ").strip(), secret, audience=GATEWAY_AUDIENCE
                )
                active_policy.check(principal, Permission.COMPUTE_SERVERLESS)
            except InvalidTokenError:
                self._reply(401, {"error": "invalid or missing token"})
                return
            except PermissionDeniedError:
                self._reply(403, {"error": "forbidden"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > MAX_REQUEST_BYTES:
                self._reply(413, {"error": "request too large or empty"})
                return
            try:
                event = json.loads(self.rfile.read(length))
            except ValueError:
                self._reply(400, {"error": "invalid JSON"})
                return
            self._reply(200, handle(event, allowed_modules=allowed))

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, name="datakern-gateway", daemon=True).start()
    return server


# --------------------------------------------------------------------------- #
# Target
# --------------------------------------------------------------------------- #
class ServerlessTarget:
    kind = "serverless"

    def __init__(self, provider: ServerlessProvider, *, function_name: str = "datakern-worker") -> None:
        self.provider = provider
        self.function_name = function_name

    def describe(self) -> dict[str, Any]:
        return {"target": self.kind, "function": self.function_name, "provider": type(self.provider).__name__}

    def run(self, fn: Callable[..., Any], kwargs: Mapping[str, Any], codec: str = "json") -> TaskOutcome:
        if codec != "json":
            raise ComputeError("serverless targets only accept the json codec (no pickle over the network)")
        request = build_request(fn, kwargs)
        response = self.provider.invoke(self.function_name, request)
        if response.get("status") != "ok":
            raise RemoteExecutionError(
                f"{request['fn']['module']}:{request['fn']['qualname']} on serverless: "
                f"{response.get('error_type', 'Error')}: {response.get('error', 'unknown error')}",
                remote_type=response.get("error_type"),
            )
        placement = {**self.describe(), "cold_start": response.get("cold_start")}
        return TaskOutcome(
            denormalize(json.loads(response["output"])), float(response.get("duration_s", 0.0)), placement
        )
