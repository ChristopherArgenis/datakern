"""Data Scientist workspace: experiment branches and inference contracts (Layer 3).

Training runs as ordinary DAG nodes (on GPUs/containers through
:class:`datakern.deploy.HybridExecutor`); model packaging and serving build on
these inference contracts.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from datakern._canonical import fingerprint
from datakern._tabular import Records
from datakern.contracts.schema import Contract
from datakern.contracts.validator import enforce
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace

_MODEL_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]{0,127}$")


@dataclass(frozen=True)
class InferenceContract:
    """Binds a model version to the contracts of its inputs and outputs."""

    model_name: str
    model_version: str
    input: Contract
    output: Contract

    def __post_init__(self) -> None:
        if not _MODEL_NAME_RE.match(self.model_name):
            raise ValueError(f"invalid model name {self.model_name!r}")

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.to_dict())

    def validate_input(self, data: Any) -> Records:
        return enforce(data, self.input)

    def validate_output(self, data: Any) -> Records:
        return enforce(data, self.output)

    def to_dict(self) -> dict[str, Any]:
        return {
            "model_name": self.model_name,
            "model_version": self.model_version,
            "input": self.input.to_dict(),
            "output": self.output.to_dict(),
        }


class DataScientistWorkspace(RoleWorkspace):
    def experiment(self, name: str, start: str = "HEAD", *, checkout: bool = True) -> str:
        """Fork an isolated experiment branch ``exp/<name>`` from ``start``."""
        return self.branch(f"exp/{name}", start, checkout=checkout)

    def training_data(self, name: str, rev: str = "HEAD") -> Records:
        return self.read(name, rev)

    def register_inference_contract(
        self, model_name: str, model_version: str, *, input: Contract, output: Contract
    ) -> InferenceContract:
        self._require(Permission.CONTRACT_REGISTER_INFERENCE)
        return InferenceContract(model_name, model_version, input, output)
