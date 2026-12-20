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


# --------------------------------------------------------------------------- #
# Layer 3 (datakern.ml) fixtures
# --------------------------------------------------------------------------- #
def make_churn_rows(
    n: int, *, seed: int = 0, shift: float = 0.0, flip: float = 0.0, start: int = 0
) -> list[dict]:
    """Synthetic churn data: risk falls with tenure and rises with support tickets."""
    import math
    import random

    rng = random.Random(seed)
    out = []
    for i in range(n):
        tenure = rng.randint(0, 60)
        tickets = rng.randint(0, 8) + int(shift)
        z = -0.06 * tenure + 0.5 * tickets - 0.5
        churned = rng.random() < 1 / (1 + math.exp(-z))
        if flip and rng.random() < flip:
            churned = not churned
        out.append(
            {"customer_id": f"c{start + i:05d}", "tenure": tenure, "tickets": tickets, "churned": churned}
        )
    return out


@pytest.fixture
def churn_rows():
    return make_churn_rows


@pytest.fixture
def churn_contracts():
    from datakern.ml import InferenceContract

    inp = Contract.define(
        "cnt_churn_in", "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "tenure", "type": "int64", "min": 0},
            {"name": "tickets", "type": "int64", "min": 0},
        ],
    )  # fmt: skip
    out = Contract.define(
        "cnt_churn_out", "1.0.0",
        [
            {"name": "customer_id", "type": "string"},
            {"name": "score", "type": "float64", "min": 0, "max": 1},
            {"name": "score_label", "type": "bool"},
        ],
    )  # fmt: skip

    def contract_for(version: str = "1.0.0", name: str = "churn") -> InferenceContract:
        return InferenceContract(name, version, inp, out)

    return contract_for


@pytest.fixture
def churn_package(churn_contracts):
    """``build(version, model=None)`` -> a packaged logistic model trained on 600 rows."""
    from datakern.ml import LogisticRegression, ModelPackage

    train = make_churn_rows(600, seed=1)

    def build(version: str = "1.0.0", model=None, **kwargs):
        model = model or LogisticRegression(["tenure", "tickets"], lr=0.3, epochs=150).fit(train, "churned")
        return ModelPackage.build(
            "churn", version, model, churn_contracts(version), passthrough=["customer_id"], **kwargs
        )

    build.train = train
    return build
