from __future__ import annotations

import gzip
import importlib.util
import io
import tarfile
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def rb():
    spec = importlib.util.spec_from_file_location(
        "reproducible_build", ROOT / "tools" / "reproducible_build.py"
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _wheel(path: Path, order: list[str], date: tuple[int, ...]) -> None:
    with zipfile.ZipFile(path, "w") as zf:
        for name in order:
            info = zipfile.ZipInfo(name, date_time=date)
            info.external_attr = 0o755 << 16
            zf.writestr(info, f"content of {name}")


def _sdist(path: Path, order: list[str], mtime: int, uid: int) -> None:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tf:
        for name in order:
            data = f"content of {name}".encode()
            info = tarfile.TarInfo(name)
            info.size, info.mtime, info.uid, info.uname = len(data), mtime, uid, "someone"
            tf.addfile(info, io.BytesIO(data))
    with gzip.GzipFile(path, "wb", mtime=mtime) as gz:
        gz.write(raw.getvalue())


def test_wheels_built_differently_normalize_to_identical_bytes(rb, tmp_path):
    a, b = tmp_path / "a.whl", tmp_path / "b.whl"
    _wheel(a, ["pkg/x.py", "pkg/a.py"], (2020, 1, 1, 0, 0, 0))
    _wheel(b, ["pkg/a.py", "pkg/x.py"], (2024, 6, 6, 6, 6, 6))
    for p in (a, b):
        rb.normalize_wheel(p, 1_700_000_000)
    assert a.read_bytes() == b.read_bytes()
    with zipfile.ZipFile(a) as zf:
        assert zf.namelist() == ["pkg/a.py", "pkg/x.py"]
        assert zf.read("pkg/x.py") == b"content of pkg/x.py"


def test_sdists_built_differently_normalize_to_identical_bytes(rb, tmp_path):
    a, b = tmp_path / "a.tar.gz", tmp_path / "b.tar.gz"
    _sdist(a, ["p/setup.cfg", "p/README.md"], 1, 1000)
    _sdist(b, ["p/README.md", "p/setup.cfg"], 999_999, 0)
    for p in (a, b):
        rb.normalize_sdist(p, 1_700_000_000)
    assert a.read_bytes() == b.read_bytes()
    with tarfile.open(a) as tf:
        members = tf.getmembers()
        assert [m.name for m in members] == ["p/README.md", "p/setup.cfg"]
        assert {(m.mtime, m.uid, m.uname) for m in members} == {(1_700_000_000, 0, "")}


def test_build_requirements_are_pinned_with_hashes():
    text = (ROOT / "tools" / "build-requirements.txt").read_text()
    requirement = [line for line in text.splitlines() if line and not line.startswith("#")]
    assert requirement[0].startswith("setuptools==")
    assert "--hash=sha256:" in text
