from __future__ import annotations

from pathlib import Path

import pytest

from datakern import Contract, Repository

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def contract() -> Contract:
    return Contract.load(ROOT / "configs" / "contracts.default.json")


@pytest.fixture
def rows() -> list[dict]:
    return [
        {"user_id": "u1", "session_count": 3, "churn_probability": 0.10},
        {"user_id": "u2", "session_count": 0, "churn_probability": 0.85},
        {"user_id": "u3", "session_count": 12, "churn_probability": 0.02},
    ]


@pytest.fixture
def repo(tmp_path: Path) -> Repository:
    return Repository.init(tmp_path)
