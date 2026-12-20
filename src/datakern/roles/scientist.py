"""Data Scientist workspace: isolated experiments, tracked runs, validation and staging (Layer 3).

Training happens on experiment branches (``exp/<name>``): runs, sweeps and
staging registrations are committed there, never on a protected branch.
Production only changes when a Platform Admin promotes a validated model.
Training itself can run anywhere (``datakern.deploy.HybridExecutor`` for
containers or serverless); the run records what it used and produced.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from datakern._tabular import Records
from datakern.contracts.schema import Contract
from datakern.core.exceptions import ModelError, PermissionDeniedError
from datakern.ml.evaluation import ValidationReport, ValidationSuite
from datakern.ml.inference import InferenceContract
from datakern.ml.packaging import ModelPackage
from datakern.ml.registry import ModelRegistry, registration_changes
from datakern.ml.tracking import (
    COMPLETED,
    Run,
    RunRecord,
    SweepResult,
    artifacts_dataset,
    best_run,
    runs_dataset,
)
from datakern.roles.rbac import Permission
from datakern.roles.workspace import RoleWorkspace
from datakern.state.commit import Commit

__all__ = ["DataScientistWorkspace", "InferenceContract"]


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

    def log_experiment(
        self,
        name: str,
        *,
        params: Mapping[str, Any],
        metrics: Mapping[str, float],
        message: str | None = None,
    ) -> Commit:
        """Record an experiment's hyper-parameters and metrics as dataset ``experiment_<name>``.

        Experiments live on (unprotected) experiment branches; production
        branches only change through promotion by a Platform Admin.
        """
        self._require(Permission.MODEL_TRAIN, action="log_experiment", target=name)
        branch = self.repo.current_branch()
        if branch is None or self.policy.is_protected(branch):
            raise PermissionDeniedError(
                f"experiments are recorded on an experiment branch, not on {branch or 'a detached HEAD'!r}",
                principal=self.principal,
                permission=Permission.MODEL_TRAIN,
            )
        row: dict[str, Any] = {"experiment": name}
        row.update({f"param_{k}": v for k, v in sorted(params.items())})
        row.update({f"metric_{k}": float(v) for k, v in sorted(metrics.items())})
        return self._commit(
            message or f"experiment {name}",
            data={f"experiment_{name}": [row]},
            include_staged=False,
            metadata={"experiment": name, "params": dict(params), "metrics": dict(metrics)},
        )

    def experiment_results(self, name: str, rev: str = "HEAD") -> dict[str, Any]:
        """The recorded row of experiment ``name`` at ``rev``."""
        rows = self.read(f"experiment_{name}", rev)
        return dict(rows[0])

    # Tracked runs ---------------------------------------------------- #
    def _experiment_branch(self, permission: Permission, action: str, target: str) -> str:
        branch = self.repo.current_branch()
        if branch is None or self.policy.is_protected(branch):
            raise PermissionDeniedError(
                f"{action} runs on an experiment branch, not on {branch or 'a detached HEAD'!r}",
                principal=self.principal,
                permission=permission,
            )
        return branch

    def start_run(
        self,
        experiment: str,
        *,
        params: Mapping[str, Any] | None = None,
        packages: Iterable[str] = (),
        seed: int | None = None,
        tags: Mapping[str, Any] | None = None,
    ) -> Run:
        """Open a tracked training run; use it as a context manager.

        The run is committed (``runs.<experiment>``) on the experiment branch
        that was checked out when it started, even if HEAD moves meanwhile.
        """
        self._require(Permission.MODEL_TRAIN, action="start_run", target=experiment)
        branch = self._experiment_branch(Permission.MODEL_TRAIN, "training", experiment)

        def reader(name: str, rev: str) -> tuple[list[dict[str, Any]], str]:
            rows = self.read(name, rev)
            return rows, self.repo.snapshot(name, rev).id

        def committer(record: RunRecord, artifacts: list[dict[str, Any]]) -> Commit:
            return self._commit_run(branch, record, artifacts)

        return Run(
            experiment,
            reader=reader,
            committer=committer,
            params=params,
            packages=packages,
            seed=seed,
            tags=tags,
            author=self.principal.name,
        )

    def _commit_run(self, branch: str, record: RunRecord, artifacts: list[dict[str, Any]]) -> Commit:
        existing = self.repo.datasets(branch)
        rows_name = runs_dataset(record.experiment)
        rows = [dict(r) for r in self.repo.read(rows_name, branch)] if rows_name in existing else []
        data: dict[str, Any] = {rows_name: [*rows, record.to_row()]}
        if artifacts:
            art_name = artifacts_dataset(record.experiment)
            stored = [dict(r) for r in self.repo.read(art_name, branch)] if art_name in existing else []
            data[art_name] = [*stored, *artifacts]
        summary = {
            "run_id": record.run_id,
            "experiment": record.experiment,
            "status": record.status,
            "params_fingerprint": record.params_fingerprint,
            "metrics": record.metrics,
            "inputs": record.inputs,
        }
        return self._commit(
            f"run {record.run_id} ({record.experiment}, {record.status})",
            data=data,
            include_staged=False,
            branch=branch,
            metadata={"run": summary},
        )

    def sweep(
        self,
        experiment: str,
        train: Callable[[Run], Mapping[str, float] | None],
        configs: Sequence[Mapping[str, Any]],
        *,
        objective: str,
        mode: str = "max",
        packages: Iterable[str] = (),
        seed: int = 0,
    ) -> SweepResult:
        """Run ``train(run)`` once per configuration, each as its own tracked run.

        ``train`` reads ``run.params`` and returns its final metrics (or logs
        them itself). A failing configuration is recorded as ``failed`` and the
        sweep continues. Run ``i`` gets seed ``seed + i``.
        """
        self._require(Permission.MODEL_TUNE, action="sweep", target=experiment)
        if mode not in ("max", "min"):
            raise ModelError("mode must be 'max' or 'min'")
        if not configs:
            raise ModelError("sweep needs at least one configuration")
        sweep_id = f"sweep-{secrets.token_hex(4)}"
        records = []
        for i, params in enumerate(configs):
            run = self.start_run(
                experiment,
                params=params,
                packages=packages,
                seed=seed + i,
                tags={"sweep": sweep_id, "trial": i},
            )
            # A failing configuration is recorded as a failed run and the sweep goes on;
            # a run that could not be committed is an error, not a failed trial.
            try:
                with run:
                    run.log_code(train)
                    metrics = train(run)
                    if metrics:
                        run.log_metrics(metrics)
            except Exception:
                if run.commit is None:
                    raise
            records.append(run.record)
        return SweepResult(experiment, objective, mode, records)

    def _has_runs(self, experiment: str, rev: str = "HEAD") -> bool:
        return runs_dataset(experiment) in self.repo.datasets(rev)

    def runs(self, experiment: str, rev: str = "HEAD") -> list[RunRecord]:
        """Every recorded run of ``experiment`` at ``rev`` (oldest first)."""
        if not self._has_runs(experiment, rev):
            return []
        return [RunRecord.from_row(r) for r in self.read(runs_dataset(experiment), rev)]

    def run(self, experiment: str, run_id: str, rev: str = "HEAD") -> RunRecord:
        for record in self.runs(experiment, rev):
            if record.run_id == run_id:
                return record
        raise ModelError(f"run {run_id!r} not found in experiment {experiment!r} at {rev}")

    def artifact(self, experiment: str, run_id: str, name: str, rev: str = "HEAD") -> bytes:
        """Bytes of an artifact logged by a run (verified against its SHA-256)."""
        import hashlib

        for row in self.read(artifacts_dataset(experiment), rev):
            if row["run_id"] == run_id and row["name"] == name:
                content: bytes = row["content"]
                if hashlib.sha256(content).hexdigest() != row["sha256"]:
                    raise ModelError(f"artifact {name!r} of {run_id} does not match its hash")
                return content
        raise ModelError(f"run {run_id} has no artifact {name!r}")

    def best_run(self, experiment: str, objective: str, mode: str = "max", rev: str = "HEAD") -> RunRecord:
        return best_run((r for r in self.runs(experiment, rev) if r.status == COMPLETED), objective, mode)

    # Validation and staging ------------------------------------------ #
    def validate_model(
        self,
        package: ModelPackage,
        suite: ValidationSuite,
        data: Records,
        *,
        champion: ModelPackage | str | None = "production",
        champion_rev: str = "main",
        allowed_modules: tuple[str, ...] = (),
        reference: Records | None = None,
        current: Records | None = None,
    ) -> ValidationReport:
        """Run the validation gate on ``package``.

        ``champion="production"`` compares against the production version of
        the same model on ``champion_rev``, when there is one.
        """
        self._require(Permission.MODEL_TRAIN, action="validate_model", target=package.ref)
        champ: ModelPackage | None
        if champion == "production":
            registry = ModelRegistry(self.repo, champion_rev)
            live = registry.production(package.name)
            champ = (
                None
                if live is None
                else registry.load(package.name, live["version"], allowed_modules=allowed_modules)
            )
        elif isinstance(champion, str):
            raise ModelError("champion must be a ModelPackage, 'production' or None")
        else:
            champ = champion
        return suite.run(package, data, champion=champ, reference=reference, current=current)

    def register_model(
        self, package: ModelPackage, report: ValidationReport, *, message: str | None = None
    ) -> Commit:
        """Register ``package`` in ``staging`` on the current experiment branch.

        Requires a passing validation report for this exact package fingerprint.
        """
        self._require(Permission.MODEL_REGISTER_STAGING, action="register_model", target=package.ref)
        branch = self._experiment_branch(
            Permission.MODEL_REGISTER_STAGING, "staging registration", package.ref
        )
        data, meta = registration_changes(self.repo, package, report, by=self.principal.name, rev=branch)
        return self._commit(
            message or f"register {package.ref} (staging)",
            data=data,
            include_staged=False,
            branch=branch,
            metadata={"model_registry": meta},
        )
