"""Git-like, content-addressed state repository for datasets.

On-disk layout (inside ``<root>/.datakern/``)::

    HEAD                      "ref: refs/heads/main" or a detached commit id
    refs/heads/<branch>       commit id
    logs/refs/heads/<branch>  append-only reflog (audit trail of pointer moves)
    objects/ab/cdef…          zlib(kind + NUL + payload), addressed by SHA-256(payload)
    index.json                staging area: dataset name -> snapshot id (or null = delete)
    lock                      inter-process write lock

Object kinds:

* ``data``     - canonical JSON Lines of the rows; id == manifest ``hash_sha256``.
* ``snapshot`` - dataset metadata (schema, stats, contract ref, manifest).
* ``commit``   - tree (name -> snapshot id), parents, author, message.

Every write is atomic (temp file + ``os.replace``) and all mutations of refs
and the index happen under a repository lock, so concurrent writers from
threads or processes never lose commits.
"""

from __future__ import annotations

import contextlib
import getpass
import json
import os
import re
import tempfile
import threading
import time
import zlib
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, ClassVar

from datakern._canonical import canonical_bytes, decode_records, denormalize, encode_records, sha256_hex
from datakern._tabular import Records, column_names, to_records
from datakern.contracts.manifest import build_manifest, utc_now
from datakern.contracts.schema import Contract, Schema
from datakern.contracts.validator import enforce, validate
from datakern.core.exceptions import (
    ConcurrentUpdateError,
    DirtyStateError,
    LockTimeoutError,
    NothingToCommitError,
    ObjectIntegrityError,
    ObjectNotFoundError,
    RefExistsError,
    RefNotFoundError,
    RepositoryNotFoundError,
    StateError,
)
from datakern.state.commit import Commit
from datakern.state.diff import StateDiff, diff_snapshots
from datakern.state.snapshot import Snapshot, compute_stats, infer_schema

DIRNAME = ".datakern"
DEFAULT_BRANCH = "main"
_HEX_RE = re.compile(r"^[0-9a-f]{4,64}$")
_BRANCH_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]*$")
_DATASET_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]{0,127}$")
_ANCESTRY_RE = re.compile(r"^(?P<base>.+?)(?P<suffix>(?:~\d*|\^)+)$")


def validate_branch_name(name: str) -> str:
    if not isinstance(name, str) or not name or len(name) > 200:
        raise ValueError(f"invalid branch name {name!r}")
    for segment in name.split("/"):
        if (
            not _BRANCH_SEGMENT_RE.match(segment)
            or segment.endswith(".lock")
            or ".." in segment
            or segment.endswith(".")
        ):
            raise ValueError(f"invalid branch name {name!r}")
    if name == "HEAD" or (_HEX_RE.match(name) and len(name) >= 40):
        raise ValueError(f"branch name {name!r} is reserved or ambiguous")
    return name


def validate_dataset_name(name: str) -> str:
    if not isinstance(name, str) or not _DATASET_NAME_RE.match(name):
        raise ValueError(f"invalid dataset name {name!r}: use letters, digits, '_', '-', '.' (max 128 chars)")
    return name


try:  # POSIX advisory locks are released by the kernel when a process dies.
    import fcntl as _fcntl

    _HAVE_FLOCK = True
except ImportError:  # pragma: no cover - Windows
    _HAVE_FLOCK = False


class _RepoLock:
    """Re-entrant lock: per-process ``RLock`` + inter-process lock file.

    On POSIX the lock file carries an ``flock``: if the holder crashes (even
    with SIGKILL) the kernel releases it immediately. Elsewhere the lock is the
    existence of the file (``O_EXCL``), broken after ``stale_after`` seconds.
    """

    # Shared per lock path so several Repository objects for the same
    # directory cooperate inside one process.
    _registry: ClassVar[dict[str, tuple[threading.RLock, threading.local]]] = {}
    _registry_guard = threading.Lock()

    def __init__(self, path: Path, timeout: float, stale_after: float) -> None:
        self.path = path
        self.timeout = timeout
        self.stale_after = stale_after
        key = str(path.resolve())
        with self._registry_guard:
            self._rlock, self._local = self._registry.setdefault(key, (threading.RLock(), threading.local()))

    @contextlib.contextmanager
    def __call__(self) -> Iterator[None]:
        if not self._rlock.acquire(timeout=self.timeout):
            raise LockTimeoutError(f"could not acquire repository lock within {self.timeout}s")
        depth = getattr(self._local, "depth", 0)
        try:
            fd = self._acquire_file() if depth == 0 else None
            self._local.depth = depth + 1
            try:
                yield
            finally:
                self._local.depth = depth
                if depth == 0:
                    # Unlink while still holding the lock: waiters re-check the inode.
                    with contextlib.suppress(FileNotFoundError):
                        self.path.unlink()
                    if fd is not None:
                        os.close(fd)  # releases the flock
        finally:
            self._rlock.release()

    def _acquire_file(self) -> int | None:
        if _HAVE_FLOCK:
            return self._acquire_flock()
        self._acquire_exclusive()
        return None

    def _acquire_flock(self) -> int:
        deadline = time.monotonic() + self.timeout
        delay = 0.001
        while True:
            fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o644)
            try:
                _fcntl.flock(fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                if time.monotonic() >= deadline:
                    raise LockTimeoutError(f"repository is locked by another process ({self.path})") from None
                time.sleep(delay)
                delay = min(delay * 2, 0.05)
                continue
            try:
                # The previous holder may have unlinked the file we locked: only
                # the inode currently at ``path`` counts.
                same = os.fstat(fd).st_ino == os.stat(self.path).st_ino
            except FileNotFoundError:
                same = False
            if not same:
                os.close(fd)
                continue
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode())
            return fd

    def _acquire_exclusive(self) -> None:
        deadline = time.monotonic() + self.timeout
        delay = 0.001
        while True:
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            except FileExistsError:
                self._break_if_stale()
                if time.monotonic() >= deadline:
                    raise LockTimeoutError(
                        f"repository is locked by another process ({self.path}); "
                        "remove the file if no datakern process is running"
                    ) from None
                time.sleep(delay)
                delay = min(delay * 2, 0.05)
                continue
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{os.getpid()}\n")
            return

    def _break_if_stale(self) -> None:
        try:
            age = time.time() - self.path.stat().st_mtime
        except FileNotFoundError:
            return
        if age > self.stale_after:
            with contextlib.suppress(FileNotFoundError):
                self.path.unlink()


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


def _last_line(path: Path, chunk: int = 8192) -> bytes:
    """Last non-empty line of ``path`` (reads backwards: O(line), not O(file))."""
    try:
        fh = path.open("rb")
    except FileNotFoundError:
        return b""
    with fh:
        end = fh.seek(0, os.SEEK_END)
        buf = b""
        pos = end
        while pos > 0:
            step = min(chunk, pos)
            pos -= step
            fh.seek(pos)
            buf = fh.read(step) + buf
            stripped = buf.rstrip(b"\r\n")
            if b"\n" in stripped:
                return stripped.rsplit(b"\n", 1)[1]
        return buf.rstrip(b"\r\n")


def _default_author() -> str:
    try:
        return getpass.getuser()
    except Exception:  # pragma: no cover - no user database
        return "unknown"


class Repository:
    """A datakern state repository rooted at ``root``.

    Typical use::

        repo = Repository.init("project")
        repo.commit("raw ingest", data={"events": rows})
        repo.branch("exp_feature_v2", checkout=True)
        repo.commit("new feature", data={"events": new_rows})
        print(repo.diff("main", "exp_feature_v2").summary())
    """

    def __init__(self, root: str | Path, *, lock_timeout: float = 30.0, stale_lock_after: float = 300.0):
        self.root = Path(root).resolve()
        self.dir = self.root / DIRNAME
        if not (self.dir / "HEAD").is_file():
            raise RepositoryNotFoundError(f"no datakern repository at {self.root}")
        self._lock = _RepoLock(self.dir / "lock", lock_timeout, stale_lock_after)

    # ------------------------------------------------------------------ #
    # construction
    # ------------------------------------------------------------------ #
    @classmethod
    def init(
        cls, root: str | Path = ".", *, default_branch: str = DEFAULT_BRANCH, **kwargs: Any
    ) -> Repository:
        """Create a repository (idempotent: an existing one is simply opened)."""
        validate_branch_name(default_branch)
        base = Path(root).resolve() / DIRNAME
        if not (base / "HEAD").is_file():
            for sub in ("objects", "refs/heads", "logs/refs/heads"):
                (base / sub).mkdir(parents=True, exist_ok=True)
            _atomic_write(base / "HEAD", f"ref: refs/heads/{default_branch}\n".encode())
        return cls(root, **kwargs)

    @classmethod
    def open(cls, root: str | Path = ".", **kwargs: Any) -> Repository:
        return cls(root, **kwargs)

    @classmethod
    def discover(cls, start: str | Path = ".", **kwargs: Any) -> Repository:
        """Open the nearest repository at or above ``start``."""
        path = Path(start).resolve()
        for candidate in (path, *path.parents):
            if (candidate / DIRNAME / "HEAD").is_file():
                return cls(candidate, **kwargs)
        raise RepositoryNotFoundError(f"no datakern repository at or above {path}")

    def __repr__(self) -> str:
        return f"Repository({str(self.root)!r}, head={self.current_branch() or self.head_commit_id()})"

    # ------------------------------------------------------------------ #
    # object store
    # ------------------------------------------------------------------ #
    def _object_path(self, object_id: str) -> Path:
        return self.dir / "objects" / object_id[:2] / object_id[2:]

    def _write_object(self, kind: str, payload: bytes) -> str:
        object_id = sha256_hex(payload)
        path = self._object_path(object_id)
        if path.exists():
            try:
                self._read_object(object_id, kind)
                return object_id  # deduplicated: identical content already stored
            except (ObjectIntegrityError, OSError):
                pass  # a corrupted or planted object is repaired by rewriting it
        _atomic_write(path, zlib.compress(kind.encode() + b"\0" + payload))
        return object_id

    def _read_object(self, object_id: str, expected_kind: str | None = None) -> tuple[str, bytes]:
        path = self._object_path(object_id)
        try:
            raw = zlib.decompress(path.read_bytes())
        except FileNotFoundError:
            raise ObjectNotFoundError(object_id) from None
        except zlib.error as exc:
            raise ObjectIntegrityError(f"object {object_id} is corrupted: {exc}") from None
        kind, sep, payload = raw.partition(b"\0")
        if not sep or sha256_hex(payload) != object_id:
            raise ObjectIntegrityError(f"object {object_id} does not match its content address")
        kind_str = kind.decode()
        if expected_kind is not None and kind_str != expected_kind:
            raise ObjectIntegrityError(f"object {object_id} is a {kind_str}, expected {expected_kind}")
        return kind_str, payload

    def _read_json_object(self, object_id: str, kind: str) -> dict[str, Any]:
        _, payload = self._read_object(object_id, kind)
        # Objects are written with the canonical encoding (tagged floats and
        # datetimes, escaped "$" keys): decode it symmetrically.
        data: dict[str, Any] = denormalize(json.loads(payload))
        return data

    def has_object(self, object_id: str) -> bool:
        return self._object_path(object_id).exists()

    def verify(self) -> list[str]:
        """Check every stored object; return ids of corrupted ones."""
        bad = []
        for path in (self.dir / "objects").glob("*/*"):
            if path.name.startswith(".tmp-"):
                continue
            object_id = path.parent.name + path.name
            try:
                self._read_object(object_id)
            except ObjectIntegrityError:
                bad.append(object_id)
        return sorted(bad)

    # ------------------------------------------------------------------ #
    # refs
    # ------------------------------------------------------------------ #
    def _ref_path(self, branch: str) -> Path:
        return self.dir / "refs" / "heads" / branch

    def _read_head(self) -> str:
        return (self.dir / "HEAD").read_text(encoding="utf-8").strip()

    def current_branch(self) -> str | None:
        """Name of the checked-out branch, or ``None`` when HEAD is detached."""
        head = self._read_head()
        return head[len("ref: refs/heads/") :] if head.startswith("ref: ") else None

    def _branch_tip(self, branch: str) -> str | None:
        try:
            return self._ref_path(branch).read_text(encoding="utf-8").strip() or None
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            return None

    def head_commit_id(self) -> str | None:
        branch = self.current_branch()
        return self._branch_tip(branch) if branch is not None else self._read_head()

    def branches(self) -> dict[str, str]:
        heads = self.dir / "refs" / "heads"
        out = {}
        for path in sorted(heads.rglob("*")):
            if path.is_file() and not path.name.startswith(".tmp-"):
                out[path.relative_to(heads).as_posix()] = path.read_text(encoding="utf-8").strip()
        return out

    def _set_ref(self, branch: str, new: str, *, expected: str | None, action: str) -> None:
        """Compare-and-swap a branch pointer and append to its reflog (caller holds the lock)."""
        current = self._branch_tip(branch)
        if current != expected:
            raise ConcurrentUpdateError(f"branch {branch!r} moved from {expected} to {current} during update")
        _atomic_write(self._ref_path(branch), (new + "\n").encode())
        log = self.dir / "logs" / "refs" / "heads" / branch
        log.parent.mkdir(parents=True, exist_ok=True)
        entry = {"old": current, "new": new, "at": utc_now(), "by": _default_author(), "action": action}
        with log.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, sort_keys=True) + "\n")

    def reflog(self, branch: str | None = None) -> list[dict[str, Any]]:
        """Audit trail of every move of ``branch`` (newest last)."""
        branch = branch or self.current_branch()
        if branch is None:
            raise StateError("HEAD is detached; name a branch")
        log = self.dir / "logs" / "refs" / "heads" / branch
        if not log.exists():
            return []
        return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line]

    def resolve(self, rev: str = "HEAD") -> str:
        """Resolve a revision to a full commit id.

        Accepts ``HEAD``, branch names, full or abbreviated (>= 4 hex) commit
        ids, and ancestry suffixes ``~N`` / ``^`` (first parent), e.g. ``main~2``.
        """
        if not isinstance(rev, str) or not rev:
            raise RefNotFoundError(rev)
        match = _ANCESTRY_RE.match(rev)
        if match and match.group("base") and not self._is_plain_ref(rev):
            commit_id = self.resolve(match.group("base"))
            steps = 0
            for token in re.findall(r"~\d*|\^", match.group("suffix")):
                steps += int(token[1:] or 1) if token.startswith("~") else 1
            for _ in range(steps):
                parent = self.get_commit(commit_id).parent
                if parent is None:
                    raise RefNotFoundError(f"{rev}: history is not that deep")
                commit_id = parent
            return commit_id
        if rev == "HEAD":
            head = self.head_commit_id()
            if head is None:
                raise RefNotFoundError("HEAD has no commits yet")
            return head
        tip = self._branch_tip(rev) if self._is_valid_branch(rev) else None
        if tip is not None:
            return tip
        if _HEX_RE.match(rev):
            if len(rev) == 64:
                if self.has_object(rev):
                    return rev
            else:
                matches = [
                    p.parent.name + p.name for p in (self.dir / "objects" / rev[:2]).glob(rev[2:] + "*")
                ]
                commits = [m for m in matches if self._is_commit(m)]
                if len(commits) == 1:
                    return commits[0]
                if len(commits) > 1:
                    raise RefNotFoundError(f"ambiguous commit prefix {rev!r}")
        raise RefNotFoundError(f"unknown revision {rev!r}")

    def _is_valid_branch(self, name: str) -> bool:
        try:
            validate_branch_name(name)
        except ValueError:
            return False
        return True

    def _is_plain_ref(self, rev: str) -> bool:
        return self._is_valid_branch(rev) and self._branch_tip(rev) is not None

    def _is_commit(self, object_id: str) -> bool:
        try:
            self._read_object(object_id, "commit")
        except (ObjectNotFoundError, ObjectIntegrityError):
            return False
        return True

    # ------------------------------------------------------------------ #
    # reading state
    # ------------------------------------------------------------------ #
    def get_commit(self, rev: str = "HEAD") -> Commit:
        commit_id = rev if len(rev) == 64 and self.has_object(rev) else self.resolve(rev)
        return Commit.from_payload(commit_id, self._read_json_object(commit_id, "commit"))

    def get_snapshot_by_id(self, snapshot_id: str) -> Snapshot:
        return Snapshot.from_payload(snapshot_id, self._read_json_object(snapshot_id, "snapshot"))

    def tree(self, rev: str = "HEAD") -> dict[str, str]:
        """Dataset name -> snapshot id at ``rev`` (empty before the first commit)."""
        if rev == "HEAD" and self.head_commit_id() is None:
            return {}
        return dict(self.get_commit(rev).tree)

    def datasets(self, rev: str = "HEAD") -> list[str]:
        return sorted(self.tree(rev))

    def snapshot(self, name: str, rev: str = "HEAD") -> Snapshot:
        tree = self.tree(rev)
        if name not in tree:
            raise KeyError(f"dataset {name!r} does not exist at {rev}")
        return self.get_snapshot_by_id(tree[name])

    def read(self, name: str, rev: str = "HEAD") -> Records:
        """Materialize a dataset's rows at ``rev``."""
        snap = self.snapshot(name, rev)
        _, payload = self._read_object(snap.data_hash, "data")
        return decode_records(payload)

    def read_snapshot(self, snapshot_id: str) -> Records:
        """Materialize the rows of a snapshot by id (immutable: same id, same rows)."""
        snap = self.get_snapshot_by_id(snapshot_id)
        _, payload = self._read_object(snap.data_hash, "data")
        return decode_records(payload)

    def log(self, rev: str = "HEAD", *, limit: int | None = None) -> list[Commit]:
        """First-parent history, newest first."""
        if rev == "HEAD" and self.head_commit_id() is None:
            return []
        out: list[Commit] = []
        commit_id: str | None = self.resolve(rev)
        while commit_id is not None and (limit is None or len(out) < limit):
            commit = self.get_commit(commit_id)
            out.append(commit)
            commit_id = commit.parent
        return out

    def is_ancestor(self, ancestor: str, descendant: str) -> bool:
        target = self.resolve(ancestor)
        stack, seen = [self.resolve(descendant)], set()
        while stack:
            cid = stack.pop()
            if cid == target:
                return True
            if cid in seen:
                continue
            seen.add(cid)
            stack.extend(self.get_commit(cid).parents)
        return False

    # ------------------------------------------------------------------ #
    # staging
    # ------------------------------------------------------------------ #
    def _index_path(self) -> Path:
        return self.dir / "index.json"

    def _read_index(self) -> dict[str, str | None]:
        try:
            data: dict[str, str | None] = json.loads(self._index_path().read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        return data

    def _write_index(self, index: Mapping[str, str | None]) -> None:
        if index:
            _atomic_write(self._index_path(), json.dumps(dict(index), sort_keys=True).encode())
        else:
            with contextlib.suppress(FileNotFoundError):
                self._index_path().unlink()

    def status(self) -> dict[str, str | None]:
        """Staged changes: name -> snapshot id (``None`` marks a staged removal)."""
        return self._read_index()

    def materialize(
        self,
        name: str,
        data: Any,
        *,
        contract: Contract | None = None,
        upstream_sources: tuple[str, ...] | list[str] = (),
        execution_id: str | None = None,
        inherit_schema: bool = True,
    ) -> Snapshot:
        """Write data + snapshot objects without staging them.

        With a ``contract`` the data is validated first (raising
        :class:`~datakern.core.exceptions.ContractViolationError`) and a
        cryptographic manifest is embedded in the snapshot.

        Without a contract the schema is, by default, inherited from the
        dataset's snapshot at HEAD when the new rows still conform to it, so
        diffs compare like with like; otherwise it is inferred from the rows.
        Inheriting a schema never carries over a contract certification.
        """
        validate_dataset_name(name)
        records = enforce(data, contract) if contract is not None else to_records(data)
        manifest = None
        if contract is not None:
            manifest = build_manifest(
                records,
                contract,
                dataset_name=name,
                upstream_sources=upstream_sources,
                execution_id=execution_id,
                validate_data=False,
            )
        payload = encode_records(records)
        data_id = self._write_object("data", payload)
        snap = Snapshot(
            id="",
            name=name,
            data_hash=data_id,
            row_count=len(records),
            byte_size=len(payload),
            schema=contract.schema
            if contract is not None
            else self._schema_for(name, records, inherit_schema),
            stats=compute_stats(records),
            contract=contract.ref if contract is not None else None,
            manifest=manifest,
        )
        snap_id = self._write_object("snapshot", canonical_bytes(snap.to_payload()))
        return Snapshot.from_payload(snap_id, snap.to_payload())

    def _schema_for(self, name: str, records: Records, inherit: bool) -> Schema:
        if inherit:
            try:
                previous = self.snapshot(name).schema
            except (KeyError, StateError):
                previous = None
            if (
                previous is not None
                and set(column_names(records)) == set(previous.names)
                and validate(records, previous).ok
            ):
                return previous
        return infer_schema(records)

    def stage(self, name: str, data: Any, *, contract: Contract | None = None, **kwargs: Any) -> Snapshot:
        """Materialize ``data`` as dataset ``name`` and add it to the staging area."""
        snap = self.materialize(name, data, contract=contract, **kwargs)
        with self._lock():
            index = self._read_index()
            index[name] = snap.id
            self._write_index(index)
        return snap

    def stage_removal(self, name: str) -> None:
        validate_dataset_name(name)
        with self._lock():
            index = self._read_index()
            index[name] = None
            self._write_index(index)

    def unstage(self, name: str | None = None) -> None:
        """Drop ``name`` (or everything) from the staging area."""
        with self._lock():
            index = self._read_index()
            if name is None:
                index.clear()
            else:
                index.pop(name, None)
            self._write_index(index)

    # ------------------------------------------------------------------ #
    # writing history
    # ------------------------------------------------------------------ #
    def commit(
        self,
        message: str,
        *,
        data: Mapping[str, Any] | None = None,
        contracts: Mapping[str, Contract] | None = None,
        snapshots: Mapping[str, Snapshot] | None = None,
        include_staged: bool = True,
        author: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        allow_empty: bool = False,
        expected_branch: str | None = None,
        branch: str | None = None,
    ) -> Commit:
        """Record the staged changes (plus ``data``) as a new commit on HEAD.

        ``expected_branch`` makes the commit fail with
        :class:`~datakern.core.exceptions.ConcurrentUpdateError` unless that
        branch is still checked out when the commit is written (closes the
        gap between an authorization check and the write).

        ``data`` maps dataset names to tabular data; ``contracts`` optionally
        maps the same names to contracts to validate and certify against.
        ``snapshots`` adds already materialized snapshots. With
        ``include_staged=False`` the staging area is neither committed nor
        cleared. Materialization happens outside the lock; tree construction
        and the branch update are one atomic step.

        ``branch`` commits on top of that branch's tip without checking it out
        (HEAD and the staging area are untouched; requires ``include_staged=False``).
        """
        if not isinstance(message, str) or not message.strip():
            raise ValueError("commit message must be a non-empty string")
        if branch is not None and include_staged:
            raise ValueError("committing to another branch requires include_staged=False")
        contracts = contracts or {}
        unknown = set(contracts) - set(data or {})
        if unknown:
            raise ValueError(f"contracts given for datasets not in data: {sorted(unknown)}")
        fresh: dict[str, str | None] = {
            name: self.materialize(name, rows, contract=contracts.get(name)).id
            for name, rows in (data or {}).items()
        }
        for name, snap in (snapshots or {}).items():
            validate_dataset_name(name)
            if not self.has_object(snap.id):
                raise ObjectNotFoundError(snap.id)
            fresh[name] = snap.id

        target = branch
        with self._lock():
            if target is not None:
                branch = target
                parent = self._branch_tip(target)
                if parent is None:
                    raise RefNotFoundError(f"branch {target!r} does not exist")
            else:
                branch = self.current_branch()
                if expected_branch is not None and branch != expected_branch:
                    raise ConcurrentUpdateError(
                        f"expected to commit on {expected_branch!r} but HEAD is on {branch!r}"
                    )
                parent = self.head_commit_id()
            tree = dict(self.get_commit(parent).tree) if parent else {}
            staged = self._read_index() if include_staged else {}
            changes: dict[str, str | None] = {**staged, **fresh}
            for name, snap_id in changes.items():
                if snap_id is None:
                    tree.pop(name, None)
                else:
                    tree[name] = snap_id
            if parent is not None and not allow_empty and tree == dict(self.get_commit(parent).tree):
                if include_staged:
                    self._write_index({})
                raise NothingToCommitError("commit would not change any dataset")
            if parent is None and not tree and not allow_empty:
                raise NothingToCommitError("nothing staged")

            commit = Commit(
                id="",
                tree=tree,
                parents=(parent,) if parent else (),
                message=message.strip(),
                author=author or _default_author(),
                timestamp_utc=utc_now(),
                metadata=dict(metadata or {}),
            )
            commit_id = self._write_object("commit", canonical_bytes(commit.to_payload()))
            if branch is not None:
                self._set_ref(branch, commit_id, expected=parent, action=f"commit: {commit.message}")
            else:
                _atomic_write(self.dir / "HEAD", (commit_id + "\n").encode())
            if include_staged:
                self._write_index({})
        return Commit.from_payload(commit_id, commit.to_payload())

    def branch(self, name: str, start: str = "HEAD", *, checkout: bool = False) -> str:
        """Create branch ``name`` at ``start``; returns the commit id it points to."""
        validate_branch_name(name)
        with self._lock():
            if self._branch_tip(name) is not None:
                raise RefExistsError(f"branch {name!r} already exists")
            for existing in self.branches():
                if existing.startswith(name + "/") or name.startswith(existing + "/"):
                    raise RefExistsError(f"branch {name!r} conflicts with {existing!r}")
            commit_id = self.resolve(start)
            self._set_ref(name, commit_id, expected=None, action=f"branch: from {start}")
            if checkout:
                self.checkout(name)
        return commit_id

    def checkout(self, rev: str, *, force: bool = False) -> None:
        """Point HEAD at a branch (attached) or a commit (detached)."""
        with self._lock():
            if self._read_index() and not force:
                raise DirtyStateError("staging area is not empty; commit or unstage first")
            if force:
                self._write_index({})
            if self._is_valid_branch(rev) and self._branch_tip(rev) is not None:
                _atomic_write(self.dir / "HEAD", f"ref: refs/heads/{rev}\n".encode())
            elif (
                self._is_valid_branch(rev) and self.head_commit_id() is None and rev == self.current_branch()
            ):
                return  # empty repository, already on that branch
            else:
                _atomic_write(self.dir / "HEAD", (self.resolve(rev) + "\n").encode())

    def delete_branch(self, name: str) -> None:
        with self._lock():
            if name == self.current_branch():
                raise StateError("cannot delete the checked-out branch")
            path = self._ref_path(name)
            if not path.exists():
                raise RefNotFoundError(f"branch {name!r} does not exist")
            path.unlink()

    def fast_forward(self, branch: str, rev: str, *, reason: str | None = None) -> str:
        """Move ``branch`` forward to ``rev``; refuses anything but a fast-forward."""
        with self._lock():
            current = self._branch_tip(branch)
            if current is None:
                raise RefNotFoundError(f"branch {branch!r} does not exist")
            target = self.resolve(rev)
            if current == target:
                return target
            if not self.is_ancestor(current, target):
                raise StateError(f"{rev} does not contain {branch!r} ({current[:12]}): not a fast-forward")
            action = f"promote: {rev}" + (f" ({reason})" if reason else "")
            self._set_ref(branch, target, expected=current, action=action)
            return target

    # ------------------------------------------------------------------ #
    # audit trail
    # ------------------------------------------------------------------ #
    def audit(self, event: Mapping[str, Any]) -> dict[str, Any]:
        """Append ``event`` to the hash-chained audit log and return the stored entry.

        Each entry stores the SHA-256 of the previous line, so editing or
        deleting any past entry breaks the chain (see :meth:`audit_log`).
        """
        path = self.dir / "audit.log"
        with self._lock():
            last = _last_line(path)
            prev = sha256_hex(last) if last else "0" * 64
            entry = {**dict(event), "at": utc_now(), "prev": prev}
            line = json.dumps(entry, sort_keys=True, ensure_ascii=False, default=str)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        return entry

    def audit_head(self) -> tuple[int, str]:
        """``(entry_count, sha256_of_last_entry)``: an anchor to keep outside the repository.

        The hash chain detects edits, deletions and reordering *inside* the
        log, but someone able to rewrite the file can truncate its tail or
        regenerate the whole chain. Recording this anchor elsewhere (a ticket,
        a CI log, another system) and passing it to :meth:`audit_log` detects
        both.
        """
        path = self.dir / "audit.log"
        with self._lock():
            lines = path.read_bytes().splitlines() if path.exists() else []
        return len(lines), sha256_hex(lines[-1]) if lines else "0" * 64

    def audit_log(
        self, *, verify: bool = True, anchor: tuple[int, str] | None = None
    ) -> list[dict[str, Any]]:
        """All audit entries, oldest first.

        With ``verify`` the hash chain is checked; with ``anchor`` (from
        :meth:`audit_head`) the log must still contain that entry, unchanged.
        Raises :class:`ObjectIntegrityError` on any mismatch.
        """
        path = self.dir / "audit.log"
        lines = path.read_bytes().splitlines() if path.exists() else []
        entries = []
        prev = "0" * 64
        for number, raw in enumerate(lines, start=1):
            try:
                entry = json.loads(raw)
            except ValueError:
                raise ObjectIntegrityError(f"audit log entry {number} is not valid JSON") from None
            if verify and (not isinstance(entry, dict) or entry.get("prev") != prev):
                raise ObjectIntegrityError(f"audit log tampered with at entry {number}")
            prev = sha256_hex(raw)
            entries.append(entry)
        if anchor is not None:
            count, digest = anchor
            if count > len(lines):
                raise ObjectIntegrityError(
                    f"audit log truncated: {len(lines)} entries, anchor expects {count}"
                )
            if count and sha256_hex(lines[count - 1]) != digest:
                raise ObjectIntegrityError(f"audit log rewritten: entry {count} does not match its anchor")
        return entries

    def rollback(self, to: str = "HEAD~1", *, branch: str | None = None, reason: str | None = None) -> str:
        """Move a branch pointer back to ``to`` (deterministic, history-preserving).

        Objects are never deleted, and the move is recorded in the reflog, so a
        rollback can itself be undone by rolling forward to the previous id.
        """
        with self._lock():
            branch = branch or self.current_branch()
            if branch is None:
                raise StateError("HEAD is detached; name the branch to roll back")
            current = self._branch_tip(branch)
            if current is None:
                raise RefNotFoundError(f"branch {branch!r} does not exist")
            rev = to.replace("HEAD", branch, 1) if to.startswith("HEAD") else to
            target = self.resolve(rev)
            action = f"rollback: to {to}" + (f" ({reason})" if reason else "")
            self._set_ref(branch, target, expected=current, action=action)
            return target

    # ------------------------------------------------------------------ #
    # orchestration
    # ------------------------------------------------------------------ #
    def engine(self, executor: Any = None, **kwargs: Any) -> Any:
        """A :class:`~datakern.core.engine.Engine` that keeps checkpoints and
        run records inside this repository (``.datakern/checkpoints`` and
        ``.datakern/runs``)."""
        from datakern.core.engine import Engine

        return Engine.for_repository(self, executor, **kwargs)

    def runs(self) -> list[Any]:
        """Run records of pipelines executed with :meth:`engine`, oldest first."""
        from datakern.core.runs import LocalRunStore

        return list(LocalRunStore(self.dir / "runs"))

    def diff(self, base: str | None = "HEAD~1", target: str = "HEAD") -> StateDiff:
        """Structural + statistical diff of every dataset between two revisions."""
        base_id = self.resolve(base) if base is not None else None
        target_id = self.resolve(target)
        tree_a = dict(self.get_commit(base_id).tree) if base_id else {}
        tree_b = dict(self.get_commit(target_id).tree)
        datasets = {}
        for name in sorted(tree_a.keys() | tree_b.keys()):
            a = self.get_snapshot_by_id(tree_a[name]) if name in tree_a else None
            b = self.get_snapshot_by_id(tree_b[name]) if name in tree_b else None
            datasets[name] = diff_snapshots(name, a, b)
        return StateDiff(base=base_id, target=target_id, datasets=datasets)
