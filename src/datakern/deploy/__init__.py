"""Hybrid infrastructure: local, process, container and serverless compute targets."""

from datakern.deploy.container import ContainerTarget, ProcessTarget, TaskOutcome
from datakern.deploy.executor import HybridExecutor
from datakern.deploy.hybrid_router import ComputeKind, ResourceProfile, RoutingDecision, route
from datakern.deploy.serverless import (
    HttpServerlessProvider,
    LocalServerlessProvider,
    ServerlessTarget,
    handle,
    lambda_handler,
    serve_gateway,
)
from datakern.deploy.worker import CallableRef, callable_ref

__all__ = [
    "CallableRef",
    "ComputeKind",
    "ContainerTarget",
    "HttpServerlessProvider",
    "HybridExecutor",
    "LocalServerlessProvider",
    "ProcessTarget",
    "ResourceProfile",
    "RoutingDecision",
    "ServerlessTarget",
    "TaskOutcome",
    "callable_ref",
    "handle",
    "lambda_handler",
    "route",
    "serve_gateway",
]
