"""Content-addressed checkpoints for pipeline nodes.

A node's checkpoint key is derived from *what* it computes, never from *when*:

    key = SHA-256(node name, code fingerprint, node version, upstream output hashes)

so re-running a DAG after a failure, or after editing one node, recomputes only
the nodes whose code or inputs changed. Everything upstream that is still
valid is loaded from the store; everything downstream of a change is
invalidated automatically because its input hashes change.

Codecs
------
* ``"json"`` (default): canonical encoding from :mod:`datakern._canonical`.
  Safe to load from an untrusted store, deterministic, but limited to
  JSON-like values (records, dicts, lists, scalars, dates, decimals, bytes).
* ``"pickle"``: any picklable object (e.g. models). Loading a pickle can run
  arbitrary code, so only use it with a store you trust.
"""

from __future__ import annotations

import contextlib
import hashlib
import inspect
import json
import marshal
import os
import pickle
import tempfile
import textwrap
import threading
import zlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from datakern._canonical import canonical_bytes, denormalize, sha256_hex
from datakern.core.exceptions import CheckpointError, SerializationError

CODECS = ("json", "pickle")
_FORMAT_VERSION = 1


# --------------------------------------------------------------------------- #
# Fingerprints
# --------------------------------------------------------------------------- #
def code_fingerprint(fn: Callable[..., Any]) -> str:
    """Stable hash of a callable's implementation.

    Combines the dedented source when available (stable across Python
    versions and unaffected by line moves elsewhere in the file; falls back to
    the marshalled code object) with the values the function captures:
    default arguments and closure variables. Captured values that cannot be
    canonically serialized contribute only their type name, so changes to
    them are *not* detected: give such nodes an explicit ``version``.
    """
    target = inspect.unwrap(fn)
    parts: dict[str, Any] = {}
    try:
        parts["source"] = textwrap.dedent(inspect.getsource(target))
    except (OSError, TypeError):
        code = getattr(target, "__code__", None)
        parts["code"] = sha256_hex(marshal.dumps(code)) if code is not None else repr(target)
    code = getattr(target, "__code__", None)
    closure = getattr(target, "__closure__", None) or ()
    if code is not None and closure:
        captured = {}
        for var, cell in zip(code.co_freevars, closure, strict=False):
            try:
                captured[var] = _captured(cell.cell_contents)
            except ValueError:  # empty cell
                captured[var] = None
        parts["closure"] = captured
    defaults = getattr(target, "__defaults__", None)
    if defaults:
        parts["defaults"] = [_captured(d) for d in defaults]
    kwdefaults = getattr(target, "__kwdefaults__", None)
    if kwdefaults:
        parts["kwdefaults"] = {k: _captured(v) for k, v in sorted(kwdefaults.items())}
    return sha256_hex(canonical_bytes(parts))


def _captured(value: Any) -> Any:
    try:
        canonical_bytes(value)
    except SerializationError:
        return {"type": f"{type(value).__module__}.{type(value).__qualname__}"}
    return {"value": value}


def encode_value(value: Any, codec: str) -> bytes:
    if codec == "json":
        try:
            return canonical_bytes(value)
        except SerializationError as exc:
            raise CheckpointError(f"output is not JSON-checkpointable ({exc}); use codec='pickle'") from exc
    if codec == "pickle":
        try:
            return pickle.dumps(value, protocol=5)
        except Exception as exc:
            raise CheckpointError(f"output is not picklable: {exc}") from exc
    raise CheckpointError(f"unknown codec {codec!r}; use one of {CODECS}")


def decode_value(payload: bytes, codec: str) -> Any:
    if codec == "json":
        return denormalize(json.loads(payload))
    if codec == "pickle":
        return pickle.loads(payload)
    raise CheckpointError(f"unknown codec {codec!r}")


def output_hash(value: Any, codec: str = "json") -> str:
    """Identity of a node output, used as input fingerprint downstream."""
    return sha256_hex(encode_value(value, codec))


def checkpoint_key(node: str, code_hash: str, version: str | None, input_hashes: Mapping[str, str]) -> str:
    material = {
        "format": _FORMAT_VERSION,
        "node": node,
        "code": code_hash,
        "version": version,
        "inputs": dict(sorted(input_hashes.items())),
    }
    return sha256_hex(canonical_bytes(material))


# --------------------------------------------------------------------------- #
# Stores
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Checkpoint:
    key: str
    node: str
    codec: str
    output_hash: str
    payload: bytes

    def load(self) -> Any:
        return decode_value(self.payload, self.codec)


class CheckpointStore(Protocol):
    def get(self, key: str) -> Checkpoint | None: ...

    def put(self, checkpoint: Checkpoint) -> None: ...

    def delete(self, key: str) -> None: ...

    def keys(self) -> Iterator[str]: ...


class MemoryCheckpointStore:
    """In-process store, useful for tests and notebooks."""

    def __init__(self) -> None:
        self._data: dict[str, Checkpoint] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> Checkpoint | None:
        with self._lock:
            return self._data.get(key)

    def put(self, checkpoint: Checkpoint) -> None:
        with self._lock:
            self._data[checkpoint.key] = checkpoint

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def keys(self) -> Iterator[str]:
        with self._lock:
            return iter(list(self._data))

    def __len__(self) -> int:
        return len(self._data)


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


class LocalCheckpointStore:
    """Filesystem store: ``<root>/<key[:2]>/<key>`` with an integrity-checked header.

    File layout: ``zlib(header_json + NUL + payload)`` where the header carries
    node, codec and the SHA-256 of the payload. A corrupted or truncated file
    is treated as a miss (and removed), never as a valid result.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        if len(key) != 64 or not all(c in "0123456789abcdef" for c in key):
            raise CheckpointError(f"invalid checkpoint key {key!r}")
        return self.root / key[:2] / key

    def get(self, key: str) -> Checkpoint | None:
        path = self._path(key)
        try:
            raw = zlib.decompress(path.read_bytes())
            header_raw, sep, payload = raw.partition(b"\0")
            header = json.loads(header_raw)
            if (
                not sep
                or header.get("key") != key
                or hashlib.sha256(payload).hexdigest() != header.get("payload_sha256")
            ):
                raise ValueError("integrity check failed")
            return Checkpoint(key, header["node"], header["codec"], header["output_hash"], payload)
        except FileNotFoundError:
            return None
        except (zlib.error, ValueError, KeyError, TypeError):
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
            return None

    def put(self, checkpoint: Checkpoint) -> None:
        header = {
            "key": checkpoint.key,
            "node": checkpoint.node,
            "codec": checkpoint.codec,
            "output_hash": checkpoint.output_hash,
            "payload_sha256": hashlib.sha256(checkpoint.payload).hexdigest(),
        }
        blob = json.dumps(header, sort_keys=True).encode() + b"\0" + checkpoint.payload
        _atomic_write(self._path(checkpoint.key), zlib.compress(blob))

    def delete(self, key: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            self._path(key).unlink()

    def keys(self) -> Iterator[str]:
        for path in self.root.glob("*/*"):
            if not path.name.startswith(".tmp-"):
                yield path.name

    def clear(self) -> int:
        removed = 0
        for key in list(self.keys()):
            self.delete(key)
            removed += 1
        return removed
