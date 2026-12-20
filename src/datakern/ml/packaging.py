"""Unified model packaging (Layer 3).

A :class:`ModelPackage` is everything needed to serve one model version:

* the model (``state`` flavor: class reference + JSON state, loaded through a
  module allowlist; or ``pickle``, which is only loaded with an explicit opt-in);
* its :class:`~datakern.ml.inference.InferenceContract` (input and output schemas);
* the input transformation pipeline, as serialized datakern expressions (no code);
* the software environment it was trained in (Python, platform, package versions);
* its lineage: the training run, parameters, inputs and code fingerprint.

On disk a package is a deterministic zip archive: identical content gives
identical bytes. Its manifest lists the SHA-256 of every file and the package
fingerprint covers them all, so a single changed byte is detected on load.
Serving always goes through :meth:`ModelPackage.predict`: input contract →
transformation → model → output contract.
"""

from __future__ import annotations

import hashlib
import io
import json
import pickle
import platform
import zipfile
import zlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from datakern._canonical import fingerprint
from datakern.analytics.expr import Expr, expr_from_dict
from datakern.core.exceptions import ContractViolationError, ModelError, PackageIntegrityError, ServingError
from datakern.ml.inference import InferenceContract
from datakern.ml.models import Model, model_from_state, model_ref
from datakern.ml.tracking import RunRecord, capture_environment

FORMAT = "datakern-model/1"
MANIFEST = "datakern-package.json"
MAX_PACKAGE_BYTES = 256 * 1024 * 1024
STATE, PICKLE = "state", "pickle"
_FILES = {"contract.json", "transform.json", "environment.json", "lineage.json", "metadata.json"}
_ZIP_DATE = (1980, 1, 1, 0, 0, 0)
# RuntimeError: Python < 3.12 raises it for an entry whose "encrypted" flag bit is set.
_ZIP_ERRORS = (
    zipfile.BadZipFile,
    zlib.error,
    OSError,
    EOFError,
    ValueError,
    NotImplementedError,
    KeyError,
    RuntimeError,
)


def _json(value: Any) -> bytes:
    """Canonical JSON (sorted keys, no whitespace, no NaN) that ``json.loads`` reads back verbatim."""
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    except (TypeError, ValueError) as exc:
        raise ModelError(f"package content is not plain JSON: {exc}") from None


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_verified(data: bytes) -> tuple[dict[str, Any], dict[str, bytes]]:
    """Check sizes, the manifest and every file hash; deserialize nothing.

    Any malformed archive (bad CRC, truncated stream, unsupported compression)
    surfaces as :class:`PackageIntegrityError`, never as a zipfile/zlib error.
    """
    try:
        return _read_verified_unchecked(data)
    except PackageIntegrityError:
        raise
    except _ZIP_ERRORS as exc:
        raise PackageIntegrityError(f"corrupt model package: {type(exc).__name__}: {exc}") from None


def _read_verified_unchecked(data: bytes) -> tuple[dict[str, Any], dict[str, bytes]]:
    if len(data) > MAX_PACKAGE_BYTES:
        raise PackageIntegrityError("package too large")
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise PackageIntegrityError("not a model package (bad zip)") from None
    with zf:
        infos = zf.infolist()
        if len(infos) > 16 or sum(i.file_size for i in infos) > MAX_PACKAGE_BYTES:
            raise PackageIntegrityError("package has too many or too large entries")
        names = {i.filename for i in infos}
        if MANIFEST not in names:
            raise PackageIntegrityError("package has no manifest")
        try:
            manifest = json.loads(zf.read(MANIFEST))
            header = {k: manifest[k] for k in ("format", "name", "version", "flavor")}
            hashes: dict[str, str] = dict(manifest["files"])
        except (ValueError, KeyError, TypeError):
            raise PackageIntegrityError("malformed package manifest") from None
        if header["format"] != FORMAT:
            raise PackageIntegrityError(f"unsupported package format {header['format']!r}")
        if manifest.get("fingerprint") != fingerprint({**header, "files": hashes}):
            raise PackageIntegrityError("manifest does not match its fingerprint")
        model_file = "model.pkl" if header["flavor"] == PICKLE else "model.json"
        if set(hashes) != _FILES | {model_file} or names != set(hashes) | {MANIFEST}:
            raise PackageIntegrityError("package files do not match its manifest")
        files = {}
        for path, digest in hashes.items():
            content = zf.read(path)
            if _sha(content) != digest:
                raise PackageIntegrityError(f"{path} does not match its recorded hash")
            files[path] = content

    return manifest, files


def verify_package(data: bytes) -> dict[str, Any]:
    """Verify a package's integrity without loading its model; returns its manifest."""
    manifest, _ = _read_verified(data)
    return manifest


@dataclass
class ModelPackage:
    name: str
    version: str
    model: Model
    contract: InferenceContract
    transform: tuple[tuple[str, Expr], ...] = ()
    passthrough: tuple[str, ...] = ()
    environment: dict[str, Any] = field(default_factory=dict)
    lineage: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)
    flavor: str = STATE
    _files: dict[str, bytes] = field(default_factory=dict, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.contract.model_name != self.name or self.contract.model_version != self.version:
            raise ModelError(
                f"inference contract is for {self.contract.model_name}@{self.contract.model_version}, "
                f"not {self.name}@{self.version}"
            )
        if self.flavor not in (STATE, PICKLE):
            raise ModelError(f"unknown model flavor {self.flavor!r}")
        names = [n for n, _ in self.transform]
        if len(set(names)) != len(names):
            raise ModelError("transform feature names must be unique")
        for n, e in self.transform:
            if not isinstance(e, Expr):
                raise ModelError(f"transform {n!r} is not an expression")
            if e.is_aggregate:
                raise ModelError(f"transform {n!r} aggregates; input transforms must be row-level")
        inputs = set(self.contract.input.schema.names)
        missing = sorted(
            {c for _, e in self.transform for c in e.columns()} - inputs | (set(self.passthrough) - inputs)
        )
        if missing:
            raise ModelError(f"transform/passthrough use columns not in the input contract: {missing}")
        self._files = self._serialize()

    # ---------------------------------------------------------------- #
    @classmethod
    def build(
        cls,
        name: str,
        version: str,
        model: Model,
        contract: InferenceContract,
        *,
        transform: Mapping[str, Expr] | Sequence[tuple[str, Expr]] | None = None,
        passthrough: Iterable[str] = (),
        packages: Iterable[str] = (),
        run: RunRecord | Any = None,
        metadata: Mapping[str, Any] | None = None,
        flavor: str | None = None,
    ) -> ModelPackage:
        """Package ``model``; ``packages`` are the dependencies to pin, ``run`` its training run."""
        if flavor is None:
            if not callable(getattr(model, "to_state", None)):
                raise ModelError(
                    f"{type(model).__name__} has no to_state(); implement the state protocol "
                    "or pass flavor='pickle' explicitly"
                )
            flavor = STATE
        pairs = tuple(transform.items()) if isinstance(transform, Mapping) else tuple(transform or ())
        record = getattr(run, "record", run)
        lineage = record.lineage() if isinstance(record, RunRecord) else dict(record or {})
        env_packages = set(packages)
        if isinstance(record, RunRecord):
            env_packages |= set(record.environment.get("packages", {}))
        return cls(
            name,
            version,
            model,
            contract,
            pairs,
            tuple(passthrough),
            capture_environment(env_packages),
            lineage,
            dict(metadata or {}),
            flavor,
        )

    def _model_bytes(self) -> tuple[str, bytes]:
        if self.flavor == PICKLE:
            return "model.pkl", pickle.dumps(self.model, protocol=4)
        state = self.model.to_state()  # type: ignore[attr-defined]
        return "model.json", _json({"ref": model_ref(self.model), "state": state})

    def _serialize(self) -> dict[str, bytes]:
        model_file, model_bytes = self._model_bytes()
        files = {
            model_file: model_bytes,
            "contract.json": _json(self.contract.to_dict()),
            "transform.json": _json(
                {
                    "features": [[n, e.to_dict()] for n, e in self.transform],
                    "passthrough": list(self.passthrough),
                }
            ),
            "environment.json": _json(self.environment),
            "lineage.json": _json(self.lineage),
            "metadata.json": _json(self.metadata),
        }
        hashes = {path: _sha(data) for path, data in sorted(files.items())}
        header = {"format": FORMAT, "name": self.name, "version": self.version, "flavor": self.flavor}
        manifest = {**header, "files": hashes, "fingerprint": fingerprint({**header, "files": hashes})}
        files[MANIFEST] = json.dumps(manifest, sort_keys=True, indent=2).encode()
        return files

    @property
    def fingerprint(self) -> str:
        manifest: dict[str, Any] = json.loads(self._files[MANIFEST])
        return str(manifest["fingerprint"])

    @property
    def ref(self) -> str:
        return f"{self.name}@{self.version}"

    def describe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "fingerprint": self.fingerprint,
            "flavor": self.flavor,
            "contract": self.contract.fingerprint,
            "input": self.contract.input.schema.names,
            "output": self.contract.output.schema.names,
            "features": [n for n, _ in self.transform],
            "passthrough": list(self.passthrough),
            "environment": self.environment,
            "lineage": self.lineage,
            "metadata": self.metadata,
        }

    # ---------------------------------------------------------------- #
    def to_bytes(self) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            for path in sorted(self._files):
                info = zipfile.ZipInfo(path, date_time=_ZIP_DATE)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o644 << 16
                info.create_system = 3
                zf.writestr(info, self._files[path])
        return buf.getvalue()

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.write_bytes(self.to_bytes())
        return target

    @classmethod
    def load(cls, path: str | Path, **kwargs: Any) -> ModelPackage:
        return cls.from_bytes(Path(path).read_bytes(), **kwargs)

    @classmethod
    def from_bytes(
        cls, data: bytes, *, allow_pickle: bool = False, allowed_modules: Iterable[str] = ()
    ) -> ModelPackage:
        """Load and verify a package.

        Every file must match the manifest and the manifest its fingerprint.
        A ``pickle`` model is only deserialized with ``allow_pickle=True``:
        integrity checks prove the package was not altered, not that its
        author is trustworthy.
        """
        manifest, files = _read_verified(data)
        header = {k: manifest[k] for k in ("format", "name", "version", "flavor")}
        if header["flavor"] == PICKLE and not allow_pickle:
            raise PackageIntegrityError(
                f"{header['name']}@{header['version']} is a pickle package; "
                "load it with allow_pickle=True only if you trust its author"
            )
        try:
            package = cls._from_files(header, files, allowed_modules)
        except (ModelError, ContractViolationError):
            raise
        except (ValueError, KeyError, TypeError, AttributeError, IndexError, pickle.UnpicklingError) as exc:
            # Hashes match, so this is a well-formed archive with malformed content.
            raise PackageIntegrityError(
                f"malformed model package content: {type(exc).__name__}: {exc}"
            ) from None
        model_file = "model.pkl" if header["flavor"] == PICKLE else "model.json"
        for path, content in files.items():
            # The model file is kept as verified: re-pickling (set order, protocol
            # details) or a lossy to_state() must not invalidate a sound package.
            if path != model_file and package._files[path] != content:
                raise PackageIntegrityError(f"{path} does not re-serialize to its recorded content")
        package._files = {**files, MANIFEST: json.dumps(manifest, sort_keys=True, indent=2).encode()}
        return package

    @classmethod
    def _from_files(
        cls, header: Mapping[str, Any], files: Mapping[str, bytes], allowed_modules: Iterable[str]
    ) -> ModelPackage:
        def doc(path: str) -> Any:
            return json.loads(files[path])

        if header["flavor"] == PICKLE:
            model = pickle.loads(files["model.pkl"])
        else:
            spec = doc("model.json")
            model = model_from_state(spec["ref"], spec["state"], allowed_modules)
        transform = doc("transform.json")
        return cls(
            header["name"],
            header["version"],
            model,
            InferenceContract.from_dict(doc("contract.json")),
            tuple((n, expr_from_dict(e)) for n, e in transform["features"]),
            tuple(transform["passthrough"]),
            doc("environment.json"),
            doc("lineage.json"),
            doc("metadata.json"),
            header["flavor"],
        )

    # ---------------------------------------------------------------- #
    def check_environment(self, *, strict: bool = False) -> list[str]:
        """Differences between the recorded environment and this interpreter."""
        recorded = self.environment
        problems = []
        here_py = platform.python_version().rsplit(".", 1)[0]
        rec_py = str(recorded.get("python", "")).rsplit(".", 1)[0]
        if rec_py and rec_py != here_py:
            problems.append(f"python {rec_py} recorded, {here_py} running")
        current = capture_environment(recorded.get("packages", {}))["packages"]
        for pkg, version in sorted(recorded.get("packages", {}).items()):
            if current.get(pkg) != version:
                problems.append(f"{pkg} {version} recorded, {current.get(pkg)} installed")
        if strict and problems:
            raise ModelError(f"{self.ref}: environment mismatch: " + "; ".join(problems))
        return problems

    def features(self, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        """Apply the input transformation (identity when there is none)."""
        if not self.transform:
            return [dict(r) for r in rows]
        fns = [(n, e.compiled()) for n, e in self.transform]
        return [{n: fn(r) for n, fn in fns} for r in rows]

    def predict(self, rows: Any) -> list[dict[str, Any]]:
        """Input contract → transformation → model → output contract."""
        inputs = self.contract.validate_input(rows)
        feats = self.features(inputs)
        try:
            out = list(self.model.predict(feats))
        except ContractViolationError:
            raise
        except Exception as exc:
            raise ServingError(f"{self.ref}: model failed: {type(exc).__name__}: {exc}") from exc
        if len(out) != len(inputs):
            raise ServingError(f"{self.ref}: model returned {len(out)} rows for {len(inputs)} inputs")
        if not all(isinstance(o, Mapping) for o in out):
            raise ServingError(f"{self.ref}: model must return one mapping per row")
        merged = [{**{p: i[p] for p in self.passthrough}, **o} for i, o in zip(inputs, out, strict=True)]
        return self.contract.validate_output(merged)

    def __repr__(self) -> str:
        return f"ModelPackage({self.ref}, {self.flavor}, {self.fingerprint[:12]})"


__all__ = ["FORMAT", "ModelPackage", "verify_package"]
