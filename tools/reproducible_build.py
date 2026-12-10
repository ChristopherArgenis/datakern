#!/usr/bin/env python3
"""Deterministic packaging for datakern.

Builds the wheel and sdist from a pristine copy of the git-tracked files, then
normalizes both archives so that the same commit always yields byte-identical
artifacts:

* entries sorted by name,
* timestamps pinned to ``SOURCE_DATE_EPOCH`` (default: last commit time),
* ownership and permission bits normalized,
* gzip header without file name or wall-clock time.

Outputs ``<out>/SHA256SUMS`` and ``<out>/build-manifest.json``.

Usage::

    python tools/reproducible_build.py             # build into dist/
    python tools/reproducible_build.py --check     # build twice and compare
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ZIP_EPOCH_MIN = 315532800  # 1980-01-01, earliest timestamp a zip can store


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def source_date_epoch() -> int:
    env = os.environ.get("SOURCE_DATE_EPOCH")
    if env:
        return int(env)
    try:
        return int(git("log", "-1", "--format=%ct"))
    except (subprocess.CalledProcessError, FileNotFoundError, ValueError):
        return ZIP_EPOCH_MIN


def pristine_tree(dest: Path) -> None:
    """Copy exactly the files git tracks (working-tree content)."""
    for rel in sorted(git("ls-files", "-z").split("\0")):
        if not rel:
            continue
        src = ROOT / rel
        if not src.is_file():  # deleted but not yet committed
            continue
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, target)


def build_env(venv: Path) -> Path:
    """Isolated virtualenv with the pinned, hash-verified build backend."""
    subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True, capture_output=True)
    python = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    subprocess.run(
        [
            str(python),
            "-m",
            "pip",
            "install",
            "--quiet",
            "--disable-pip-version-check",
            "--no-deps",
            "--require-hashes",
            "-r",
            str(ROOT / "tools" / "build-requirements.txt"),
        ],
        check=True,
        capture_output=True,
    )
    return python


def build_raw(python: Path, tree: Path, out: Path, epoch: int) -> list[Path]:
    env = {**os.environ, "SOURCE_DATE_EPOCH": str(epoch), "PYTHONHASHSEED": "0"}
    # Artifact names go to a file: setuptools logs to stdout.
    result = out.parent / "artifacts.json"
    code = (
        # setuptools rewrites sys.argv while building: read the arguments first.
        "import json, sys; o, r = sys.argv[1], sys.argv[2]; from setuptools import build_meta as b; "
        "names = [b.build_wheel(o), b.build_sdist(o)]; "
        "open(r, 'w').write(json.dumps(names))"
    )
    proc = subprocess.run(
        [str(python), "-c", code, str(out), str(result)],
        cwd=tree,
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-4000:] + proc.stderr[-4000:])
        raise SystemExit(f"build backend failed with exit code {proc.returncode}")
    return [out / n for n in json.loads(result.read_text())]


def normalize_wheel(path: Path, epoch: int) -> None:
    date_time = time.gmtime(max(epoch, ZIP_EPOCH_MIN))[:6]
    with zipfile.ZipFile(path) as src:
        entries = [(info.filename, src.read(info.filename)) for info in src.infolist()]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as dst:
        for name, data in sorted(entries):
            info = zipfile.ZipInfo(name, date_time=date_time)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o644 & 0xFFFF) << 16
            info.create_system = 3  # unix
            dst.writestr(info, data)
    path.write_bytes(buffer.getvalue())


def normalize_sdist(path: Path, epoch: int) -> None:
    members = []
    with tarfile.open(path, "r:gz") as src:
        for m in src.getmembers():
            data = src.extractfile(m).read() if m.isfile() else None  # type: ignore[union-attr]
            members.append((m, data))
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as dst:
        for m, data in sorted(members, key=lambda md: md[0].name):
            info = tarfile.TarInfo(m.name)
            info.type = m.type
            info.mtime = epoch
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            info.mode = 0o755 if m.isdir() else 0o644
            if data is not None:
                info.size = len(data)
                dst.addfile(info, io.BytesIO(data))
            else:
                dst.addfile(info)
    compressed = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=compressed, mtime=epoch, compresslevel=9) as gz:
        gz.write(raw.getvalue())
    path.write_bytes(compressed.getvalue())


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build(out: Path, python: Path) -> dict[str, object]:
    epoch = source_date_epoch()
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="datakern-build-") as tmp:
        tree, raw_out = Path(tmp) / "src", Path(tmp) / "out"
        tree.mkdir()
        raw_out.mkdir()
        pristine_tree(tree)
        artifacts = []
        for artifact in build_raw(python, tree, raw_out, epoch):
            if artifact.suffix == ".whl":
                normalize_wheel(artifact, epoch)
            else:
                normalize_sdist(artifact, epoch)
            final = out / artifact.name
            shutil.copyfile(artifact, final)
            artifacts.append(final)

    try:
        commit = git("rev-parse", "HEAD")
        dirty = bool(git("status", "--porcelain", "--untracked-files=no"))
    except (subprocess.CalledProcessError, FileNotFoundError):
        commit, dirty = None, None
    backend = subprocess.run(
        [str(python), "-c", "import setuptools; print(setuptools.__version__)"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    manifest: dict[str, object] = {
        "project": "datakern",
        "source_date_epoch": epoch,
        "git_commit": commit,
        "git_dirty": dirty,
        "builder": {
            "python": platform.python_version(),
            "setuptools": backend,
        },
        "artifacts": [{"file": a.name, "sha256": sha256(a), "size": a.stat().st_size} for a in artifacts],
    }
    (out / "SHA256SUMS").write_text("".join(f"{sha256(a)}  {a.name}\n" for a in sorted(artifacts)))
    (out / "build-manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(ROOT / "dist"))
    parser.add_argument("--check", action="store_true", help="build twice and require identical bytes")
    args = parser.parse_args(argv)

    with tempfile.TemporaryDirectory(prefix="datakern-venv-") as venv_dir:
        python = build_env(Path(venv_dir))
        return _run(args, python)


def _run(args: argparse.Namespace, python: Path) -> int:
    first = build(Path(args.out), python)
    for a in first["artifacts"]:  # type: ignore[attr-defined]
        print(f"{a['sha256']}  {a['file']}")
    if not args.check:
        return 0
    with tempfile.TemporaryDirectory(prefix="datakern-recheck-") as tmp:
        second = build(Path(tmp), python)
    a = {x["file"]: x["sha256"] for x in first["artifacts"]}  # type: ignore[attr-defined]
    b = {x["file"]: x["sha256"] for x in second["artifacts"]}  # type: ignore[attr-defined]
    if a != b:
        print("NOT REPRODUCIBLE:", json.dumps({"first": a, "second": b}, indent=2), file=sys.stderr)
        return 1
    print("reproducible: both builds are byte-identical")
    return 0


if __name__ == "__main__":
    sys.exit(main())
