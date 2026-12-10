"""Hybrid routing: choose container or serverless compute per pipeline node.

Implements the infrastructure decision matrix of section 5 of the spec.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class ComputeKind(str, Enum):
    CONTAINER = "container"  # stateful / intensive
    SERVERLESS = "serverless"  # stateless / ephemeral


@dataclass(frozen=True)
class ResourceProfile:
    gpu: bool = False
    memory_mb: int = 512
    expected_duration_s: float = 1.0
    stateful: bool = False
    streaming: bool = False
    invocations_per_hour: float = 1.0
    latency_sensitive: bool = False


@dataclass(frozen=True)
class RoutingDecision:
    kind: ComputeKind
    reasons: tuple[str, ...]


# Typical FaaS limits; overridable per deployment in Bloque 3.
SERVERLESS_MAX_MEMORY_MB = 10_240
SERVERLESS_MAX_DURATION_S = 900.0
HOT_PATH_INVOCATIONS_PER_HOUR = 10_000.0


def route(profile: ResourceProfile) -> RoutingDecision:
    reasons = []
    if profile.gpu:
        reasons.append("needs persistent GPU access")
    if profile.stateful:
        reasons.append("keeps state between invocations")
    if profile.streaming:
        reasons.append("continuous streaming workload")
    if profile.memory_mb > SERVERLESS_MAX_MEMORY_MB:
        reasons.append(f"memory {profile.memory_mb} MB exceeds serverless limit")
    if profile.expected_duration_s > SERVERLESS_MAX_DURATION_S:
        reasons.append(f"duration {profile.expected_duration_s}s exceeds serverless limit")
    if profile.latency_sensitive and profile.invocations_per_hour >= HOT_PATH_INVOCATIONS_PER_HOUR:
        reasons.append("hot latency-sensitive path (avoid cold starts)")
    if reasons:
        return RoutingDecision(ComputeKind.CONTAINER, tuple(reasons))
    return RoutingDecision(ComputeKind.SERVERLESS, ("stateless, short and bursty: scale to zero when idle",))
