"""Signed access tokens for protected endpoints (telemetry, serverless gateway).

Format: ``base64url(payload_json) "." base64url(HMAC-SHA256(secret, payload_b64))``.
The payload carries the principal name, its roles, issue/expiry times, an
optional audience and a random token id. Verification uses a constant-time
comparison, rejects expired, not-yet-valid or wrong-audience tokens, and
re-validates the roles (an unknown role invalidates the token).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from typing import Any

from datakern.core.exceptions import PermissionDeniedError, PolicyError
from datakern.roles.rbac import Principal

MIN_SECRET_BYTES = 32
CLOCK_SKEW_S = 30
_MAX_TOKEN_LENGTH = 4096


class InvalidTokenError(PermissionDeniedError):
    """A token is malformed, forged, expired or for another audience."""


def generate_secret() -> bytes:
    return secrets.token_bytes(MIN_SECRET_BYTES)


def _check_secret(secret: bytes) -> bytes:
    if not isinstance(secret, (bytes, bytearray)) or len(secret) < MIN_SECRET_BYTES:
        raise ValueError(f"token secret must be at least {MIN_SECRET_BYTES} bytes")
    return bytes(secret)


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _sign(secret: bytes, body: str) -> str:
    return _b64(hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest())


def issue_token(
    principal: Principal,
    secret: bytes,
    *,
    ttl_s: float = 3600,
    audience: str | None = None,
    now: float | None = None,
) -> str:
    key = _check_secret(secret)
    if ttl_s <= 0:
        raise ValueError("ttl_s must be positive")
    issued = int(now if now is not None else time.time())
    payload: dict[str, Any] = {
        "sub": principal.name,
        "roles": sorted(r.value for r in principal.roles),
        "iat": issued,
        "exp": issued + int(ttl_s),
        "jti": secrets.token_hex(8),
    }
    if audience is not None:
        payload["aud"] = audience
    body = _b64(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode())
    return f"{body}.{_sign(key, body)}"


def verify_token(
    token: str, secret: bytes, *, audience: str | None = None, now: float | None = None
) -> Principal:
    """Return the token's principal or raise :class:`InvalidTokenError`."""
    key = _check_secret(secret)
    if not isinstance(token, str) or len(token) > _MAX_TOKEN_LENGTH or token.count(".") != 1:
        raise InvalidTokenError("malformed token")
    body, signature = token.split(".")
    if not hmac.compare_digest(_sign(key, body), signature):
        raise InvalidTokenError("invalid token signature")
    try:
        payload = json.loads(_unb64(body))
        name, roles = payload["sub"], payload["roles"]
        issued, expires = int(payload["iat"]), int(payload["exp"])
    except (ValueError, KeyError, TypeError):
        raise InvalidTokenError("malformed token payload") from None
    current = now if now is not None else time.time()
    if current > expires:
        raise InvalidTokenError("token expired")
    if issued > current + CLOCK_SKEW_S:
        raise InvalidTokenError("token not yet valid")
    if payload.get("aud") != audience:
        raise InvalidTokenError("token audience mismatch")
    try:
        return Principal(name, roles)
    except PolicyError as exc:
        raise InvalidTokenError(f"token carries invalid roles: {exc}") from None
