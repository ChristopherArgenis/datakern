"""Layer 3: data science and inference.

* :mod:`~datakern.ml.tracking`: isolated training runs (params, metric history,
  inputs pinned to snapshots, environment, code), hyper-parameter sweeps;
* :mod:`~datakern.ml.evaluation`: metrics, drift statistics and the validation
  gate (degradation, data/concept drift, latency) that runs before registration;
* :mod:`~datakern.ml.packaging`: deterministic, hash-verified model packages with
  their inference contract, input transformation and dependencies;
* :mod:`~datakern.ml.registry`: staging → production → rollback, versioned in the
  repository;
* :mod:`~datakern.ml.serving`: batch, HTTP/JSON RPC and streaming inference over
  one :class:`Predictor`.

Role-aware entry points live on the workspaces: ``DataScientistWorkspace``
(``start_run``, ``sweep``, ``validate_model``, ``register_model``),
``PlatformAdminWorkspace`` (``promote_model``, ``rollback_model``) and every
workspace (``load_model``, ``score_batch``).
"""

from __future__ import annotations

from datakern.ml.evaluation import (
    METRICS,
    ConceptDrift,
    DataDrift,
    LatencyBudget,
    MetricFloor,
    NoDegradation,
    PageHinkley,
    ValidationReport,
    ValidationSuite,
    ks_2samp,
    psi,
    score,
)
from datakern.ml.inference import InferenceContract
from datakern.ml.models import (
    LinearRegression,
    LogisticRegression,
    MajorityClassifier,
    Model,
    train_test_split,
)
from datakern.ml.packaging import ModelPackage, verify_package
from datakern.ml.registry import ARCHIVED, PRODUCTION, STAGING, ModelRegistry
from datakern.ml.serving import (
    DriftMonitor,
    ModelClient,
    Predictor,
    StreamScorer,
    batch_predict,
    serve_models,
)
from datakern.ml.tracking import (
    IntUniform,
    LogUniform,
    Run,
    RunRecord,
    SweepResult,
    Uniform,
    best_run,
    capture_environment,
    grid,
    random_search,
)

__all__ = [
    "ARCHIVED",
    "METRICS",
    "PRODUCTION",
    "STAGING",
    "ConceptDrift",
    "DataDrift",
    "DriftMonitor",
    "InferenceContract",
    "IntUniform",
    "LatencyBudget",
    "LinearRegression",
    "LogUniform",
    "LogisticRegression",
    "MajorityClassifier",
    "MetricFloor",
    "Model",
    "ModelClient",
    "ModelPackage",
    "ModelRegistry",
    "NoDegradation",
    "PageHinkley",
    "Predictor",
    "Run",
    "RunRecord",
    "StreamScorer",
    "SweepResult",
    "Uniform",
    "ValidationReport",
    "ValidationSuite",
    "batch_predict",
    "best_run",
    "capture_environment",
    "grid",
    "ks_2samp",
    "psi",
    "random_search",
    "score",
    "serve_models",
    "train_test_split",
    "verify_package",
]
