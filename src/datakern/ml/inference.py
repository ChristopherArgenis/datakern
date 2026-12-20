"""Inference contracts: the input and output schemas a model version promises to honour."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from datakern._canonical import fingerprint
from datakern._tabular import Records
from datakern.contracts.schema import Contract
from datakern.contracts.validator import enforce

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

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> InferenceContract:
        return cls(
            data["model_name"],
            data["model_version"],
            Contract.from_dict(data["input"]),
            Contract.from_dict(data["output"]),
        )


__all__ = ["InferenceContract"]
