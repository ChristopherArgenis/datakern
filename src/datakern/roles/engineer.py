"""Data Engineer workspace: contracts, ingestion and certified datasets (Layer 1)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from datakern.contracts.manifest import Manifest
from datakern.contracts.schema import Contract, Field
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace
from datakern.state.commit import Commit


@dataclass(frozen=True)
class IngestResult:
    commit: Commit
    manifest: Manifest


class DataEngineerWorkspace(RoleWorkspace):
    def define_contract(
        self,
        contract_id: str,
        version: str,
        fields: Iterable[Field | Mapping[str, Any]],
        *,
        strict: bool = True,
        dataset_name: str | None = None,
        description: str | None = None,
    ) -> Contract:
        self._require(Permission.CONTRACT_CREATE)
        return Contract.define(
            contract_id, version, fields, strict=strict, dataset_name=dataset_name, description=description
        )

    def evolve_contract(self, contract: Contract, version: str, **changes: Any) -> Contract:
        self._require(Permission.CONTRACT_MUTATE)
        return contract.evolve(version, **changes)

    def ingest(
        self,
        name: str,
        data: Any,
        contract: Contract,
        *,
        upstream_sources: Iterable[str] = (),
        message: str | None = None,
    ) -> IngestResult:
        """Validate ``data`` against ``contract``, certify it and commit it as ``name``.

        Nothing is committed when the data violates the contract.
        """
        self._require(Permission.DATA_WRITE, Permission.STATE_COMMIT)
        snap = self.repo.materialize(name, data, contract=contract, upstream_sources=tuple(upstream_sources))
        assert snap.manifest is not None
        commit = self._commit(
            message or f"ingest {name} ({contract.contract_id}@{contract.version})",
            snapshots={name: snap},
            include_staged=False,
            deploy_permission=Permission.DEPLOY_INGESTION,
            metadata={
                "manifest_sha256": snap.manifest.digest,
                "execution_id": snap.manifest.lineage.execution_id,
            },
        )
        return IngestResult(commit=commit, manifest=snap.manifest)
