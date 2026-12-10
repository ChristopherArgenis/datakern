from __future__ import annotations

import pytest

from datakern.deploy import ComputeKind, ResourceProfile, route

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    ("profile", "expected"),
    [
        (ResourceProfile(gpu=True), ComputeKind.CONTAINER),
        (ResourceProfile(streaming=True), ComputeKind.CONTAINER),
        (ResourceProfile(expected_duration_s=3600), ComputeKind.CONTAINER),
        (ResourceProfile(latency_sensitive=True, invocations_per_hour=50_000), ComputeKind.CONTAINER),
        (ResourceProfile(), ComputeKind.SERVERLESS),
        (ResourceProfile(memory_mb=2048, invocations_per_hour=3), ComputeKind.SERVERLESS),
    ],
)
def test_decision_matrix(profile, expected):
    decision = route(profile)
    assert decision.kind is expected
    assert decision.reasons


@pytest.mark.skip(reason="container/serverless execution is delivered in Bloque 3")
def test_pipeline_runs_on_hybrid_targets():  # pragma: no cover
    ...
