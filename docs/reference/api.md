# Referencia de la API

<!-- Generado por tools/gen_api_reference.py; no editar a mano. -->

Superficie pública: lo exportado en `__all__` de cada paquete. Todo lo demás es interno
y puede cambiar sin aviso. El paquete raíz `datakern` re-exporta lo más usado y añade
atajos que operan sobre el repositorio activo (`dk.init`, `dk.commit`, `dk.read`, …).

## `datakern` (atajos)

### `datakern.acting_as(principal: 'Principal', *, policy: 'Policy | None' = None) -> 'Iterator[Principal]'`

Run a block on behalf of ``principal`` (thread- and asyncio-safe).

### `datakern.branch(name: 'str', start: 'str' = 'HEAD', *, checkout: 'bool' = False) -> 'str'`

Fork the state at ``start`` into branch ``name`` (production lineage is untouched).

### `datakern.build_manifest(data: 'Any', contract: 'Contract', *, dataset_name: 'str | None' = None, upstream_sources: 'Iterable[str]' = (), execution_id: 'str | None' = None, timestamp_utc: 'str | None' = None, validate_data: 'bool' = True, include_environment: 'bool' = True) -> 'Manifest'`

Validate ``data`` against ``contract`` and certify it with a manifest.

### `datakern.checkout(rev: 'str', *, force: 'bool' = False) -> 'None'`

### `datakern.coalesce(*exprs: 'Any') -> 'Expr'`

First non-null value among ``exprs``.

### `datakern.col(name: 'str') -> 'Col'`

Reference a column.

### `datakern.commit(message: 'str', *, data: 'Mapping[str, Any] | None' = None, contracts: 'Mapping[str, Contract] | None' = None, **kwargs: 'Any') -> 'Commit'`

### `datakern.count_rows() -> 'Expr'`

Number of rows in the group (nulls included).

### `datakern.diff(base: 'str | None' = 'HEAD~1', target: 'str' = 'HEAD') -> 'StateDiff'`

### `datakern.enforce(data: 'Any', contract: 'Contract | Schema') -> 'Records'`

Validate and return the records, raising on any violation.

### `datakern.hash_split(fractions: 'Mapping[str, float]', *, seed: 'int' = 0) -> 'Split'`

### `datakern.init(path: 'str | Path' = '.', **kwargs: 'Any') -> 'Repository'`

Create (or open) a repository at ``path`` and make it the active one.

### `datakern.lazy(name: 'str', rev: 'str' = 'HEAD') -> 'LazyFrame'`

A lazy query over dataset ``name`` of the active repository, pinned to its snapshot at ``rev``.

### `datakern.lit(value: 'Any') -> 'Lit'`

A literal value.

### `datakern.log(rev: 'str' = 'HEAD', *, limit: 'int | None' = None) -> 'list[Commit]'`

### `datakern.ml` (constante)

`<module 'datakern.ml' from '<repo>/src/datakern/ml/__init__.py'>`

### `datakern.open_repo(path: 'str | Path' = '.', **kwargs: 'Any') -> 'Repository'`

Open an existing repository (searching upwards) and make it active.

### `datakern.range_split(column: 'str', bounds: 'Mapping[str, tuple[Any, Any]]') -> 'Split'`

### `datakern.read(name: 'str', rev: 'str' = 'HEAD') -> 'list[dict[str, Any]]'`

### `datakern.repo() -> 'Repository'`

The active repository; discovered from the working directory if unset.

### `datakern.requires(*permissions: 'Permission | str') -> 'Callable[[F], F]'`

Decorator: the ambient principal must hold every listed permission.

### `datakern.rollback(to: 'str' = 'HEAD~1', *, branch: 'str | None' = None, reason: 'str | None' = None) -> 'str'`

### `datakern.run(dag: 'DAG', **kwargs: 'Any') -> 'RunResult'`

Run ``dag`` with checkpoints and lineage stored in the active repository.

### `datakern.validate(data: 'Any', contract: 'Contract | Schema', *, max_violations: 'int' = 1000) -> 'ValidationReport'`

Validate tabular ``data`` against a contract (or bare schema).

### `datakern.validate_io(*, input: 'Contract | Schema | None' = None, output: 'Contract | Schema | None' = None) -> 'Callable[[F], F]'`

Decorator enforcing contracts at a function's boundaries.

### `datakern.when(condition: 'Any') -> 'When'`

## `datakern.contracts` — Contratos, validación y manifiestos (Capa 1)

Layer 1: data contracts, strict schema validation and cryptographic manifests.

### `datakern.contracts.CONTRACT_SCHEMA_URI` (constante)

`'https://specs.datakern.org/v1/contract.json'`

### `datakern.contracts.Contract` (clase)

A versioned, immutable data contract.

- `define(cls, contract_id: 'str', version: 'str', fields: 'Iterable[Field | Mapping[str, Any]]', *, strict: 'bool' = True, dataset_name: 'str | None' = None, description: 'str | None' = None) -> 'Contract'`: Convenience constructor accepting ``Field`` objects or plain dicts.
- `fingerprint` *(propiedad)*: SHA-256 of the canonical contract definition.
- `ref` *(propiedad)*: Compact reference stored alongside snapshots.
- `evolve(self, version: 'str', **changes: 'Any') -> 'Contract'`: Return a new contract version with ``changes`` applied.
- `validate(self, data: 'Any', **kwargs: 'Any') -> 'Any'`: Shortcut for :func:`datakern.contracts.validator.validate`.
- `to_dict(self) -> 'dict[str, Any]'`
- `to_json(self, *, indent: 'int | None' = 2) -> 'str'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'Contract'`
- `from_json(cls, text: 'str') -> 'Contract'`
- `load(cls, path: 'str | Path') -> 'Contract'`
- `save(self, path: 'str | Path') -> 'Path'`

### `datakern.contracts.DataType` (clase)

Logical column types. Values are the strings used in contract JSON.

- `is_integer` *(propiedad)*
- `is_float` *(propiedad)*
- `is_numeric` *(propiedad)*
- `is_orderable` *(propiedad)*: Types for which ``min``/``max`` bounds are meaningful.

### `datakern.contracts.DatasetInfo` (clase)

DatasetInfo(name: 'str', hash_sha256: 'str', row_count: 'int', byte_size: 'int')

- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.contracts.Field` (clase)

A column of a schema.

- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'Field'`

### `datakern.contracts.Lineage` (clase)

Lineage(upstream_sources: 'tuple[str, ...]', execution_id: 'str', timestamp_utc: 'str')

- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.contracts.Manifest` (clase)

Manifest(contract_id: 'str', version: 'str', dataset: 'DatasetInfo', schema: 'Schema', lineage: 'Lineage', environment: 'Mapping[str, str] | None' = None)

- `digest` *(propiedad)*: SHA-256 over the canonical manifest body (without the digest itself).
- `to_dict(self) -> 'dict[str, Any]'`
- `to_json(self, *, indent: 'int | None' = 2) -> 'str'`
- `contract(self) -> 'Contract'`: The contract this manifest certifies.
- `from_dict(cls, data: 'Mapping[str, Any]', *, verify_digest: 'bool' = True) -> 'Manifest'`
- `from_json(cls, text: 'str', *, verify_digest: 'bool' = True) -> 'Manifest'`
- `load(cls, path: 'str | Path', *, verify_digest: 'bool' = True) -> 'Manifest'`
- `save(self, path: 'str | Path') -> 'Path'`
- `verify(self, data: 'Any', *, check_contract: 'bool' = True) -> 'None'`: Raise :class:`ManifestIntegrityError` unless ``data`` matches this manifest.

### `datakern.contracts.Schema` (clase)

An ordered set of fields.

- `names` *(propiedad)*
- `field(self, name: 'str') -> 'Field'`
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'Schema'`

### `datakern.contracts.ValidationReport` (clase)

ValidationReport(contract_id: 'str | None', version: 'str | None', row_count: 'int', violations: 'list[Violation]' = <factory>, violation_count: 'int' = 0, max_violations: 'int' = 1000)

- `ok` *(propiedad)*
- `truncated` *(propiedad)*
- `add(self, violation: 'Violation') -> 'None'`
- `counts_by_code(self) -> 'dict[str, int]'`
- `summary(self, limit: 'int' = 10) -> 'str'`
- `raise_for_violations(self) -> 'None'`
- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.contracts.Violation` (clase)

Violation(code: 'str', message: 'str', field: 'str | None' = None, row: 'int | None' = None)

- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.contracts.build_manifest(data: 'Any', contract: 'Contract', *, dataset_name: 'str | None' = None, upstream_sources: 'Iterable[str]' = (), execution_id: 'str | None' = None, timestamp_utc: 'str | None' = None, validate_data: 'bool' = True, include_environment: 'bool' = True) -> 'Manifest'`

Validate ``data`` against ``contract`` and certify it with a manifest.

### `datakern.contracts.enforce(data: 'Any', contract: 'Contract | Schema') -> 'Records'`

Validate and return the records, raising on any violation.

### `datakern.contracts.environment_spec() -> 'dict[str, str]'`

Description of the runtime that produced a manifest.

### `datakern.contracts.infer_type(value: 'Any') -> 'DataType'`

Best-effort logical type of a single non-null Python value.

### `datakern.contracts.new_execution_id() -> 'str'`

Random execution id shaped like ``run_94a20b7a_81e3``.

### `datakern.contracts.validate(data: 'Any', contract: 'Contract | Schema', *, max_violations: 'int' = 1000) -> 'ValidationReport'`

Validate tabular ``data`` against a contract (or bare schema).

### `datakern.contracts.validate_io(*, input: 'Contract | Schema | None' = None, output: 'Contract | Schema | None' = None) -> 'Callable[[F], F]'`

Decorator enforcing contracts at a function's boundaries.

## `datakern.state` — Estado tipo Git para datasets

Git-like immutable state control for datasets, metadata and model weights.

### `datakern.state.ColumnDrift` (clase)

Change of a column's statistics between two snapshots.

- `mean_delta` *(propiedad)*
- `mean_shift_sigmas` *(propiedad)*: Mean shift expressed in standard deviations of the *before* state.
- `variance_ratio` *(propiedad)*
- `cardinality_ratio` *(propiedad)*

### `datakern.state.Commit` (clase)

A commit maps dataset names to snapshot ids and links to its parents.

- `short_id` *(propiedad)*
- `parent` *(propiedad)*
- `to_payload(self) -> 'dict[str, Any]'`
- `from_payload(cls, object_id: 'str', payload: 'Mapping[str, Any]') -> 'Commit'`

### `datakern.state.DatasetDiff` (clase)

DatasetDiff(name: 'str', status: 'str', before: 'Snapshot | None', after: 'Snapshot | None', schema_changes: 'tuple[SchemaChange, ...]' = (), drift: 'tuple[ColumnDrift, ...]' = ())

- `row_count_delta` *(propiedad)*
- `changed` *(propiedad)*
- `alerts(self, *, sigma_threshold: 'float' = 3.0, variance_ratio_threshold: 'float' = 4.0, cardinality_threshold: 'float' = 0.5) -> 'list[str]'`: Human-readable warnings for schema breaks and statistical shifts.
- `summary(self) -> 'str'`

### `datakern.state.Repository` (clase)

A datakern state repository rooted at ``root``.

- `init(cls, root: 'str | Path' = '.', *, default_branch: 'str' = 'main', **kwargs: 'Any') -> 'Repository'`: Create a repository (idempotent: an existing one is simply opened).
- `open(cls, root: 'str | Path' = '.', **kwargs: 'Any') -> 'Repository'`
- `discover(cls, start: 'str | Path' = '.', **kwargs: 'Any') -> 'Repository'`: Open the nearest repository at or above ``start``.
- `has_object(self, object_id: 'str') -> 'bool'`
- `verify(self) -> 'list[str]'`: Check every stored object; return ids of corrupted ones.
- `current_branch(self) -> 'str | None'`: Name of the checked-out branch, or ``None`` when HEAD is detached.
- `head_commit_id(self) -> 'str | None'`
- `branches(self) -> 'dict[str, str]'`
- `reflog(self, branch: 'str | None' = None) -> 'list[dict[str, Any]]'`: Audit trail of every move of ``branch`` (newest last).
- `resolve(self, rev: 'str' = 'HEAD') -> 'str'`: Resolve a revision to a full commit id.
- `get_commit(self, rev: 'str' = 'HEAD') -> 'Commit'`
- `get_snapshot_by_id(self, snapshot_id: 'str') -> 'Snapshot'`
- `tree(self, rev: 'str' = 'HEAD') -> 'dict[str, str]'`: Dataset name -> snapshot id at ``rev`` (empty before the first commit).
- `datasets(self, rev: 'str' = 'HEAD') -> 'list[str]'`
- `snapshot(self, name: 'str', rev: 'str' = 'HEAD') -> 'Snapshot'`
- `read(self, name: 'str', rev: 'str' = 'HEAD') -> 'Records'`: Materialize a dataset's rows at ``rev``.
- `read_snapshot(self, snapshot_id: 'str') -> 'Records'`: Materialize the rows of a snapshot by id (immutable: same id, same rows).
- `log(self, rev: 'str' = 'HEAD', *, limit: 'int | None' = None) -> 'list[Commit]'`: First-parent history, newest first.
- `is_ancestor(self, ancestor: 'str', descendant: 'str') -> 'bool'`
- `status(self) -> 'dict[str, str | None]'`: Staged changes: name -> snapshot id (``None`` marks a staged removal).
- `materialize(self, name: 'str', data: 'Any', *, contract: 'Contract | None' = None, upstream_sources: 'tuple[str, ...] | list[str]' = (), execution_id: 'str | None' = None, inherit_schema: 'bool' = True) -> 'Snapshot'`: Write data + snapshot objects without staging them.
- `stage(self, name: 'str', data: 'Any', *, contract: 'Contract | None' = None, **kwargs: 'Any') -> 'Snapshot'`: Materialize ``data`` as dataset ``name`` and add it to the staging area.
- `stage_removal(self, name: 'str') -> 'None'`
- `unstage(self, name: 'str | None' = None) -> 'None'`: Drop ``name`` (or everything) from the staging area.
- `commit(self, message: 'str', *, data: 'Mapping[str, Any] | None' = None, contracts: 'Mapping[str, Contract] | None' = None, snapshots: 'Mapping[str, Snapshot] | None' = None, include_staged: 'bool' = True, author: 'str | None' = None, metadata: 'Mapping[str, Any] | None' = None, allow_empty: 'bool' = False, expected_branch: 'str | None' = None, branch: 'str | None' = None) -> 'Commit'`: Record the staged changes (plus ``data``) as a new commit on HEAD.
- `branch(self, name: 'str', start: 'str' = 'HEAD', *, checkout: 'bool' = False) -> 'str'`: Create branch ``name`` at ``start``; returns the commit id it points to.
- `checkout(self, rev: 'str', *, force: 'bool' = False) -> 'None'`: Point HEAD at a branch (attached) or a commit (detached).
- `delete_branch(self, name: 'str') -> 'None'`
- `fast_forward(self, branch: 'str', rev: 'str', *, reason: 'str | None' = None) -> 'str'`: Move ``branch`` forward to ``rev``; refuses anything but a fast-forward.
- `audit(self, event: 'Mapping[str, Any]') -> 'dict[str, Any]'`: Append ``event`` to the hash-chained audit log and return the stored entry.
- `audit_head(self) -> 'tuple[int, str]'`: ``(entry_count, sha256_of_last_entry)``: an anchor to keep outside the repository.
- `audit_log(self, *, verify: 'bool' = True, anchor: 'tuple[int, str] | None' = None) -> 'list[dict[str, Any]]'`: All audit entries, oldest first.
- `rollback(self, to: 'str' = 'HEAD~1', *, branch: 'str | None' = None, reason: 'str | None' = None) -> 'str'`: Move a branch pointer back to ``to`` (deterministic, history-preserving).
- `engine(self, executor: 'Any' = None, **kwargs: 'Any') -> 'Any'`: A :class:`~datakern.core.engine.Engine` that keeps checkpoints and run records inside this repository (``.datakern/checkpoints`` and ``.datakern/runs``).
- `runs(self) -> 'list[Any]'`: Run records of pipelines executed with :meth:`engine`, oldest first.
- `diff(self, base: 'str | None' = 'HEAD~1', target: 'str' = 'HEAD') -> 'StateDiff'`: Structural + statistical diff of every dataset between two revisions.

### `datakern.state.SchemaChange` (clase)

SchemaChange(field: 'str', kind: 'str', before: 'Any' = None, after: 'Any' = None)

### `datakern.state.Snapshot` (clase)

Metadata of a dataset materialized in the object store.

- `to_payload(self) -> 'dict[str, Any]'`: Content of the snapshot object (``id`` is derived from it).
- `from_payload(cls, object_id: 'str', payload: 'Mapping[str, Any]') -> 'Snapshot'`

### `datakern.state.StateDiff` (clase)

Difference between two commits (``base`` → ``target``).

- `changed` *(propiedad)*
- `alerts(self, **thresholds: 'Any') -> 'list[str]'`
- `summary(self) -> 'str'`

### `datakern.state.compute_stats(records: 'Records') -> 'dict[str, dict[str, Any]]'`

Per-column statistics: null count, distinct count and numeric moments.

### `datakern.state.diff_snapshots(name: 'str', before: 'Snapshot | None', after: 'Snapshot | None') -> 'DatasetDiff'`

### `datakern.state.infer_schema(records: 'Records') -> 'Schema'`

Infer a permissive (non-strict) schema from records.

## `datakern.core` — DAGs, motor, checkpoints, registros de ejecución y excepciones

Core runtime: DAG orchestration, checkpoints, scheduling and the exception hierarchy.

### `datakern.core.AnalyticsError` (excepción)

Base class for transformation, metric and feature-snapshot errors.

### `datakern.core.Checkpoint` (clase)

Checkpoint(key: 'str', node: 'str', codec: 'str', output_hash: 'str', payload: 'bytes')

- `load(self) -> 'Any'`

### `datakern.core.CheckpointError` (excepción)

A node output cannot be checkpointed or a checkpoint is unusable.

### `datakern.core.CheckpointStore` (clase)

Base class for protocol classes.

- `get(self, key: 'str') -> 'Checkpoint | None'`
- `put(self, checkpoint: 'Checkpoint') -> 'None'`
- `delete(self, key: 'str') -> 'None'`
- `keys(self) -> 'Iterator[str]'`

### `datakern.core.ComputeError` (excepción)

A compute target failed to run a task (infrastructure, not user code).

### `datakern.core.ComputeTimeoutError` (excepción)

A remote task exceeded its time limit.

### `datakern.core.ConcurrentUpdateError` (excepción)

A reference was moved by another writer during an update.

### `datakern.core.ContractDefinitionError` (excepción)

A contract, schema or field definition is malformed.

### `datakern.core.ContractError` (excepción)

Base class for data-contract errors.

### `datakern.core.ContractViolationError` (excepción)

Data does not satisfy a contract.

### `datakern.core.CycleError` (excepción)

The pipeline graph contains a cycle.

### `datakern.core.DAG` (clase)

- `add(self, name: 'str', fn: 'Callable[..., Any]', *, depends_on: 'Iterable[str]' = (), resources: 'Mapping[str, Any] | None' = None, description: 'str | None' = None, version: 'str | None' = None, checkpoint: 'bool' = True, volatile: 'bool' = False, codec: 'str' = 'json') -> 'Node'`
- `node(self, name: 'str | None' = None, *, depends_on: 'Iterable[str]' = (), **options: 'Any') -> 'Callable[[Callable[..., Any]], Callable[..., Any]]'`: Decorator form of :meth:`add` (accepts the same keyword options).
- `nodes` *(propiedad)*
- `validate(self) -> 'None'`: Raise if a dependency is undefined or the graph has a cycle.
- `topological_order(self) -> 'list[str]'`
- `levels(self) -> 'list[list[str]]'`: Groups of nodes that can run in parallel, in execution order.
- `upstream(self, name: 'str') -> 'set[str]'`: All transitive dependencies of ``name``.
- `downstream(self, name: 'str') -> 'set[str]'`: All nodes that transitively depend on ``name``.
- `subgraph(self, targets: 'Iterable[str]') -> 'DAG'`: The minimal DAG needed to compute ``targets``.
- `critical_path(self, durations: 'Mapping[str, float] | None' = None) -> 'tuple[list[str], float]'`: Longest-duration dependency chain.

### `datakern.core.DAGError` (excepción)

A pipeline graph is malformed.

### `datakern.core.DatakernError` (excepción)

Base class for every datakern error.

### `datakern.core.DirtyStateError` (excepción)

The operation requires an empty staging area.

### `datakern.core.Engine` (clase)

- `local(cls, root: 'str | Path', executor: 'Executor | None' = None, **kwargs: 'Any') -> 'Engine'`: Engine persisting checkpoints and run records under ``root``.
- `for_repository(cls, repo: 'Repository', executor: 'Executor | None' = None, **kwargs: 'Any') -> 'Engine'`: Engine storing checkpoints and runs inside a state repository (``.datakern/``).
- `run(self, dag: 'DAG', *, targets: 'Iterable[str] | None' = None, inputs: 'Mapping[str, Any] | None' = None, execution_id: 'str | None' = None, force: 'Iterable[str]' = (), use_checkpoints: 'bool' = True, metadata: 'Mapping[str, Any] | None' = None) -> 'RunResult'`: Execute ``dag`` (or only what ``targets`` need).

### `datakern.core.ExecutionPlan` (clase)

ExecutionPlan(dag_name: 'str', stages: 'tuple[tuple[str, ...], ...]')

- `order` *(propiedad)*

### `datakern.core.ExpressionError` (excepción)

An expression or query plan is invalid, or failed on a value.

### `datakern.core.FeatureSnapshotError` (excepción)

A feature snapshot is malformed, missing or not reproducible.

### `datakern.core.LocalCheckpointStore` (clase)

Filesystem store: ``<root>/<key[:2]>/<key>`` with an integrity-checked header.

- `get(self, key: 'str') -> 'Checkpoint | None'`
- `put(self, checkpoint: 'Checkpoint') -> 'None'`
- `delete(self, key: 'str') -> 'None'`
- `keys(self) -> 'Iterator[str]'`
- `clear(self) -> 'int'`

### `datakern.core.LocalExecutor` (clase)

Runs nodes synchronously in the calling thread.

- `submit(self, fn: 'Callable[..., Any]', kwargs: 'Mapping[str, Any]') -> 'Future[Any]'`
- `shutdown(self) -> 'None'`

### `datakern.core.LocalRunStore` (clase)

Stores run records as ``<root>/<execution_id>.json``.

- `save(self, record: 'RunRecord') -> 'Path'`
- `load(self, execution_id: 'str') -> 'RunRecord'`

### `datakern.core.LockTimeoutError` (excepción)

The repository lock could not be acquired in time.

### `datakern.core.ManifestIntegrityError` (excepción)

A manifest does not match the data or was tampered with.

### `datakern.core.MemoryCheckpointStore` (clase)

In-process store, useful for tests and notebooks.

- `get(self, key: 'str') -> 'Checkpoint | None'`
- `put(self, checkpoint: 'Checkpoint') -> 'None'`
- `delete(self, key: 'str') -> 'None'`
- `keys(self) -> 'Iterator[str]'`

### `datakern.core.MetricDefinitionError` (excepción)

A metric definition is malformed or conflicts with a registered one.

### `datakern.core.ModelError` (excepción)

Base class for training, packaging, registry and serving errors (Layer 3).

### `datakern.core.ModelValidationError` (excepción)

A model failed its pre-registration validation gate.

### `datakern.core.Node` (clase)

Node(name: 'str', fn: 'Callable[..., Any]', depends_on: 'tuple[str, ...]' = (), resources: 'Mapping[str, Any]' = <factory>, description: 'str | None' = None, version: 'str | None' = None, checkpoint: 'bool' = True, volatile: 'bool' = False, codec: 'str' = 'json')

### `datakern.core.NodeExecutionError` (excepción)

A pipeline node raised while executing.

### `datakern.core.NodeRun` (clase)

NodeRun(node: 'str', status: 'str', key: 'str | None' = None, code_hash: 'str | None' = None, input_hashes: 'dict[str, str]' = <factory>, output_hash: 'str | None' = None, duration_s: 'float' = 0.0, error: 'str | None' = None, placement: 'dict[str, Any] | None' = None)

- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'NodeRun'`

### `datakern.core.NotReferenceableError` (excepción)

A callable cannot be shipped to a remote target (not importable by name).

### `datakern.core.NothingToCommitError` (excepción)

A commit would not change the tree.

### `datakern.core.ObjectIntegrityError` (excepción)

A stored object's content does not match its content address.

### `datakern.core.ObjectNotFoundError` (excepción)

An object id is unknown to the object store.

### `datakern.core.PackageIntegrityError` (excepción)

A model package is malformed or does not match its recorded hashes.

### `datakern.core.PermissionDeniedError` (excepción)

The acting principal lacks a required permission.

### `datakern.core.PolicyError` (excepción)

An RBAC policy definition is malformed.

### `datakern.core.RefExistsError` (excepción)

A branch with that name already exists.

### `datakern.core.RefNotFoundError` (excepción)

A branch, commit id or revision expression cannot be resolved.

### `datakern.core.RemoteExecutionError` (excepción)

User code raised inside a remote target.

### `datakern.core.RepositoryNotFoundError` (excepción)

No datakern repository exists at (or above) the given path.

### `datakern.core.RunRecord` (clase)

RunRecord(execution_id: 'str', dag_name: 'str', started_utc: 'str', finished_utc: 'str | None' = None, status: 'str' = 'running', nodes: 'dict[str, NodeRun]' = <factory>, metadata: 'dict[str, Any]' = <factory>)

- `computed` *(propiedad)*
- `cached` *(propiedad)*
- `lineage_of(self, node: 'str') -> 'dict[str, Any]'`: Upstream lineage tree of ``node`` with the hashes that flowed through it.
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'RunRecord'`

### `datakern.core.RunResult` (clase)

RunResult(execution_id: 'str', dag_name: 'str', outputs: 'dict[str, Any]' = <factory>, durations: 'dict[str, float]' = <factory>, order: 'list[str]' = <factory>, record: 'RunRecord | None' = None)

- `cached` *(propiedad)*
- `computed` *(propiedad)*

### `datakern.core.SerializationError` (excepción)

A value cannot be canonically serialized (and therefore hashed).

### `datakern.core.ServingError` (excepción)

A prediction request could not be served.

### `datakern.core.StateError` (excepción)

Base class for state-repository errors.

### `datakern.core.ThreadExecutor` (clase)

Runs independent nodes of a stage concurrently on a thread pool.

- `submit(self, fn: 'Callable[..., Any]', kwargs: 'Mapping[str, Any]') -> 'Future[Any]'`
- `shutdown(self) -> 'None'`

### `datakern.core.checkpoint_key(node: 'str', code_hash: 'str', version: 'str | None', input_hashes: 'Mapping[str, str]') -> 'str'`

### `datakern.core.code_fingerprint(fn: 'Callable[..., Any]') -> 'str'`

Stable hash of a callable's implementation.

### `datakern.core.plan(dag: 'DAG') -> 'ExecutionPlan'`

## `datakern.analytics` — Capa 2: expresiones, consultas perezosas y matrices

Layer 2 — analytics and exploration.

### `datakern.analytics.AGGREGATIONS` (constante)

`count`, `first`, `last`, `len`, `max`, `mean`, `median`, `min`, `n_unique`, `quantile`, `std`, `sum`, `var`

### `datakern.analytics.Expr` (clase)

An immutable expression tree node.

- `children(self) -> 'tuple[Expr, ...]'`
- `to_dict(self) -> 'dict[str, Any]'`
- `output_name` *(propiedad)*: Name of the column this expression produces, if it has an obvious one.
- `columns(self) -> 'frozenset[str]'`: Every input column the expression reads.
- `is_aggregate` *(propiedad)*
- `fingerprint` *(propiedad)*
- `evaluate(self, row: 'Row') -> 'Any'`: Value of the expression for one row (or a :class:`GroupRow`).
- `compiled(self) -> 'Fn'`
- `same_as(self, other: 'Expr') -> 'bool'`: Structural equality (``==`` builds a comparison expression instead).
- `alias(self, name: 'str') -> 'Expr'`
- `is_null(self) -> 'Expr'`
- `is_not_null(self) -> 'Expr'`
- `fill_null(self, value: 'Any') -> 'Expr'`
- `cast(self, dtype: 'str') -> 'Expr'`
- `is_in(self, values: 'Iterable[Any]') -> 'Expr'`
- `between(self, low: 'Any', high: 'Any') -> 'Expr'`: Inclusive range test.
- `abs(self) -> 'Expr'`
- `round(self, ndigits: 'int' = 0) -> 'Expr'`
- `sqrt(self) -> 'Expr'`
- `log(self) -> 'Expr'`
- `lower(self) -> 'Expr'`
- `upper(self) -> 'Expr'`
- `strip(self) -> 'Expr'`
- `str_len(self) -> 'Expr'`
- `contains(self, substring: 'str') -> 'Expr'`
- `startswith(self, prefix: 'str') -> 'Expr'`
- `endswith(self, suffix: 'str') -> 'Expr'`
- `year(self) -> 'Expr'`
- `month(self) -> 'Expr'`
- `day(self) -> 'Expr'`
- `sum(self) -> 'Expr'`
- `mean(self) -> 'Expr'`
- `min(self) -> 'Expr'`
- `max(self) -> 'Expr'`
- `count(self) -> 'Expr'`: Number of non-null values.
- `n_unique(self) -> 'Expr'`: Number of distinct non-null values.
- `std(self) -> 'Expr'`
- `var(self) -> 'Expr'`
- `median(self) -> 'Expr'`
- `quantile(self, q: 'float') -> 'Expr'`
- `first(self) -> 'Expr'`: First non-null value in row order.
- `last(self) -> 'Expr'`: Last non-null value in row order.

### `datakern.analytics.GroupBy` (clase)

- `agg(self, *exprs: 'Any', **named: 'Any') -> 'LazyFrame'`

### `datakern.analytics.LazyFrame` (clase)

A deferred query. Every method returns a new frame; nothing runs until :meth:`collect`.

- `from_records(cls, data: 'Any') -> 'LazyFrame'`: Wrap an in-memory table (rows are copied: later edits to ``data`` do not leak in).
- `scan(cls, repo: 'Repository', name: 'str', rev: 'str' = 'HEAD') -> 'LazyFrame'`: Scan dataset ``name`` as of ``rev``, pinned to that immutable snapshot.
- `plan` *(propiedad)*
- `columns` *(propiedad)*: Output columns, known without running the query.
- `fingerprint` *(propiedad)*: SHA-256 of the logical plan, including the identity of every source.
- `sources(self) -> 'list[dict[str, Any]]'`: Identities of the inputs (repository snapshots or in-memory tables): lineage.
- `explain(self, *, optimized: 'bool' = True) -> 'str'`
- `filter(self, *predicates: 'Any') -> 'LazyFrame'`
- `select(self, *exprs: 'Any', **named: 'Any') -> 'LazyFrame'`
- `with_columns(self, *exprs: 'Any', **named: 'Any') -> 'LazyFrame'`
- `drop(self, *columns: 'str') -> 'LazyFrame'`
- `rename(self, mapping: 'Mapping[str, str]') -> 'LazyFrame'`
- `group_by(self, *keys: 'str') -> 'GroupBy'`
- `agg(self, *exprs: 'Any', **named: 'Any') -> 'LazyFrame'`: Aggregate the whole frame into a single row.
- `sort(self, *by: 'str', descending: 'bool | Sequence[bool]' = False, nulls_last: 'bool' = True) -> 'LazyFrame'`
- `limit(self, n: 'int') -> 'LazyFrame'`
- `head(self, n: 'int') -> 'LazyFrame'`
- `slice(self, offset: 'int', length: 'int') -> 'LazyFrame'`
- `unique(self, subset: 'Sequence[str] | None' = None) -> 'LazyFrame'`: Drop duplicate rows (by ``subset`` columns), keeping the first occurrence.
- `join(self, other: 'LazyFrame', on: 'str | Sequence[str]', *, how: 'str' = 'inner', suffix: 'str' = '_right') -> 'LazyFrame'`
- `concat(self, *others: 'LazyFrame') -> 'LazyFrame'`
- `iter_rows(self, *, optimize_plan: 'bool' = True) -> 'Iterator[Record]'`
- `collect(self, *, optimize_plan: 'bool' = True) -> 'Records'`
- `first(self) -> 'Record | None'`
- `count(self) -> 'int'`
- `to_matrix(self, columns: 'Sequence[str] | None' = None, *, nulls: 'str | float' = 'error') -> 'Matrix'`: Numeric matrix of ``columns`` (default: all).

### `datakern.analytics.Matrix` (clase)

Row-major ``n x m`` matrix of floats with optional column names.

- `from_records(cls, records: 'Iterable[Mapping[str, Any]]', columns: 'Sequence[str]', *, nulls: 'str | float' = 'error') -> 'Matrix'`
- `shape` *(propiedad)*
- `column(self, name: 'str') -> 'list[float]'`
- `T` *(propiedad)*
- `column_means(self) -> 'list[float]'`
- `column_stds(self) -> 'list[float]'`: Sample standard deviation per column (ddof=1).
- `standardize(self) -> 'tuple[Matrix, list[float], list[float]]'`: ``(z-scores, means, stds)``; constant columns are centred but not scaled.
- `to_records(self) -> 'list[dict[str, float]]'`
- `to_numpy(self) -> 'Any'`

### `datakern.analytics.coalesce(*exprs: 'Any') -> 'Expr'`

First non-null value among ``exprs``.

### `datakern.analytics.col(name: 'str') -> 'Col'`

Reference a column.

### `datakern.analytics.count_rows() -> 'Expr'`

Number of rows in the group (nulls included).

### `datakern.analytics.explain(plan: 'Plan') -> 'str'`

### `datakern.analytics.expr_from_dict(data: 'Mapping[str, Any]', *, _depth: 'int' = 0) -> 'Expr'`

Rebuild an expression from :meth:`Expr.to_dict` output (strict; no code execution).

### `datakern.analytics.from_records(data: 'Any') -> 'LazyFrame'`

### `datakern.analytics.lit(value: 'Any') -> 'Lit'`

A literal value.

### `datakern.analytics.optimize(plan: 'Plan') -> 'Plan'`

Rewrite ``plan`` into an equivalent, cheaper physical plan.

### `datakern.analytics.scan(repo: 'Repository', name: 'str', rev: 'str' = 'HEAD') -> 'LazyFrame'`

### `datakern.analytics.when(condition: 'Any') -> 'When'`

## `datakern.analytics.metrics` — Capa 2: métricas declarativas versionadas

Declarative, versioned metrics: one definition of every number (Layer 2).

### `datakern.analytics.metrics.Metric` (clase)

An aggregate over one dataset, optionally filtered, sliceable by declared dimensions.

- `ref` *(propiedad)*
- `required_columns` *(propiedad)*
- `definition(self) -> 'dict[str, Any]'`: Everything that determines the numbers (the fingerprinted part).
- `fingerprint` *(propiedad)*
- `to_dict(self) -> 'dict[str, Any]'`
- `query(self, source: 'LazyFrame', by: 'Sequence[str]' = ()) -> 'LazyFrame'`: The lazy query computing this metric over ``source``, broken down ``by``.

### `datakern.analytics.metrics.MetricRegistry` (clase)

The catalogue of metric definitions; refuses conflicting redefinitions.

- `register(self, metric: 'AnyMetric') -> 'AnyMetric'`
- `define(self, **definition: 'Any') -> 'AnyMetric'`: Declare and register a metric from keyword arguments (same keys as the YAML form).
- `get(self, name: 'str', version: 'str | None' = None) -> 'AnyMetric'`
- `versions(self, name: 'str') -> 'list[str]'`
- `names(self) -> 'list[str]'`
- `compute(self, name: 'str', source: 'Any', *, by: 'Sequence[str]' = (), version: 'str | None' = None, rev: 'str' = 'HEAD') -> 'MetricResult'`: Compute a metric.
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'MetricRegistry'`
- `load(cls, *paths: 'str | Path') -> 'MetricRegistry'`: Load YAML or JSON metric documents (``yaml.safe_load``; no code execution).
- `to_records(self) -> 'Records'`: One row per definition, for storage as a dataset (see :data:`REGISTRY_DATASET`).
- `from_records(cls, rows: 'Iterable[Mapping[str, Any]]') -> 'MetricRegistry'`
- `from_repo(cls, repo: 'Repository', rev: 'str' = 'HEAD') -> 'MetricRegistry'`

### `datakern.analytics.metrics.MetricResult` (clase)

Values of a metric plus everything needed to reproduce them.

- `value` *(propiedad)*: The single value of an undimensioned metric.
- `lineage(self) -> 'dict[str, Any]'`

### `datakern.analytics.metrics.REGISTRY_DATASET` (constante)

`'metrics.registry'`

### `datakern.analytics.metrics.RatioMetric` (clase)

``numerator / denominator`` of two registered metrics (null when the denominator is 0 or null).

- `ref` *(propiedad)*
- `definition(self) -> 'dict[str, Any]'`
- `fingerprint` *(propiedad)*
- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.analytics.metrics.metric_from_dict(data: 'Mapping[str, Any]') -> 'AnyMetric'`

Parse one declarative definition (strict: unknown keys are errors).

### `datakern.analytics.metrics.parse_ref(ref: 'str') -> 'tuple[str, str | None]'`

``"revenue@1.0.0"`` → ``("revenue", "1.0.0")``; ``"revenue"`` → ``("revenue", None)``.

## `datakern.analytics.features` — Capa 2: feature snapshots reproducibles

Frozen, reproducible feature snapshots (Layer 2).

### `datakern.analytics.features.FeatureSet` (clase)

Declarative recipe for a feature table keyed by ``entity``.

- `feature_names` *(propiedad)*
- `label_name` *(propiedad)*
- `aggregated` *(propiedad)*
- `definition(self) -> 'dict[str, Any]'`
- `fingerprint` *(propiedad)*
- `from_dict(cls, data: 'Mapping[str, Any]', *, contract: 'Contract | None' = None) -> 'FeatureSet'`: Rebuild from :meth:`definition` output (the contract is passed separately).
- `query(self, source: 'LazyFrame') -> 'LazyFrame'`: The lazy query producing one row per entity: entity, features, label.

### `datakern.analytics.features.FeatureSnapshot` (clase)

Partitions of a feature set plus the metadata needed to reproduce them.

- `frame(self, partition: 'str') -> 'LazyFrame'`
- `materialize(self, repo: 'Repository') -> 'dict[str, Snapshot]'`: Write the partitions (certified when the set has a contract) and the metadata row.

### `datakern.analytics.features.Split` (clase)

How entities are assigned to partitions (see :func:`hash_split` and :func:`range_split`).

- `partitions` *(propiedad)*
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'Split'`
- `assign(self, row: 'Mapping[str, Any]', entity: 'str') -> 'str | None'`

### `datakern.analytics.features.dataset_name(feature_set: 'str', partition: 'str') -> 'str'`

### `datakern.analytics.features.freeze(repo: 'Repository', feature_set: 'FeatureSet', *, rev: 'str' = 'HEAD', split: 'Split | None' = None, sample: 'float | None' = None, sample_seed: 'int' = 0) -> 'FeatureSnapshot'`

Compute a feature snapshot from ``feature_set.source`` as of ``rev`` (nothing is written).

### `datakern.analytics.features.hash_split(fractions: 'Mapping[str, float]', *, seed: 'int' = 0) -> 'Split'`

### `datakern.analytics.features.load(repo: 'Repository', name: 'str', rev: 'str' = 'HEAD') -> 'FeatureSnapshot'`

Read a committed feature snapshot (partitions + metadata) at ``rev``.

### `datakern.analytics.features.meta_name(feature_set: 'str') -> 'str'`

### `datakern.analytics.features.range_split(column: 'str', bounds: 'Mapping[str, tuple[Any, Any]]') -> 'Split'`

### `datakern.analytics.features.verify(repo: 'Repository', name: 'str', rev: 'str' = 'HEAD') -> 'dict[str, Any]'`

Rebuild a committed snapshot from its recorded inputs; raise unless it is identical.

## `datakern.ml` — Capa 3: tracking, validación, paquetes, registro y serving de modelos

Layer 3: data science and inference.

### `datakern.ml.ARCHIVED` (constante)

`'archived'`

### `datakern.ml.ConceptDrift` (clase)

Does the model err more on fresh labeled data than on its holdout?

- `run(self, ctx: 'EvalContext') -> 'CheckResult'`

### `datakern.ml.DataDrift` (clase)

Feature distributions of ``current`` against ``reference`` (training) data.

- `run(self, ctx: 'EvalContext') -> 'CheckResult'`

### `datakern.ml.DriftMonitor` (clase)

Online data drift (PSI over a sliding window) and concept drift (Page-Hinkley on errors).

- `observe(self, rows: 'Iterable[Mapping[str, Any]]') -> 'list[dict[str, Any]]'`
- `observe_outcome(self, error: 'float') -> 'dict[str, Any] | None'`

### `datakern.ml.InferenceContract` (clase)

Binds a model version to the contracts of its inputs and outputs.

- `fingerprint` *(propiedad)*
- `validate_input(self, data: 'Any') -> 'Records'`
- `validate_output(self, data: 'Any') -> 'Records'`
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'InferenceContract'`

### `datakern.ml.IntUniform` (clase)

IntUniform(low: 'int', high: 'int')

- `sample(self, rng: 'random.Random') -> 'int'`

### `datakern.ml.LatencyBudget` (clase)

Latency percentiles of ``predict`` on batches of ``batch_size`` rows.

- `run(self, ctx: 'EvalContext') -> 'CheckResult'`

### `datakern.ml.LinearRegression` (clase)

Ridge regression solved exactly (normal equations, Gaussian elimination).

- `fit(self, rows: 'Rows', target: 'str') -> 'LinearRegression'`
- `predict(self, rows: 'Rows') -> 'list[dict[str, Any]]'`
- `to_state(self) -> 'dict[str, Any]'`
- `from_state(cls, state: 'Mapping[str, Any]') -> 'LinearRegression'`

### `datakern.ml.LogUniform` (clase)

LogUniform(low: 'float', high: 'float')

- `sample(self, rng: 'random.Random') -> 'float'`

### `datakern.ml.LogisticRegression` (clase)

Binary logistic regression trained with full-batch gradient descent.

- `fit(self, rows: 'Rows', target: 'str') -> 'LogisticRegression'`
- `predict_proba(self, rows: 'Rows') -> 'list[float]'`
- `predict(self, rows: 'Rows') -> 'list[dict[str, Any]]'`
- `to_state(self) -> 'dict[str, Any]'`
- `from_state(cls, state: 'Mapping[str, Any]') -> 'LogisticRegression'`

### `datakern.ml.METRICS` (constante)

| Clave | Valor |
| :--- | :--- |
| `accuracy` | `classification, higher is better` |
| `brier` | `classification, lower is better` |
| `f1` | `classification, higher is better` |
| `log_loss` | `classification, lower is better` |
| `mae` | `regression, lower is better` |
| `mse` | `regression, lower is better` |
| `precision` | `classification, higher is better` |
| `r2` | `regression, higher is better` |
| `recall` | `classification, higher is better` |
| `rmse` | `regression, lower is better` |
| `roc_auc` | `classification, higher is better` |

### `datakern.ml.MajorityClassifier` (clase)

Baseline: always predicts the training prior (score) and majority class (label).

- `fit(self, rows: 'Rows', target: 'str') -> 'MajorityClassifier'`
- `predict(self, rows: 'Rows') -> 'list[dict[str, Any]]'`
- `to_state(self) -> 'dict[str, Any]'`
- `from_state(cls, state: 'Mapping[str, Any]') -> 'MajorityClassifier'`

### `datakern.ml.MetricFloor` (clase)

Absolute performance bound on the evaluation data.

- `run(self, ctx: 'EvalContext') -> 'CheckResult'`

### `datakern.ml.Model` (clase)

Base class for protocol classes.

- `predict(self, rows: 'Rows') -> 'list[dict[str, Any]]'`

### `datakern.ml.ModelClient` (clase)

Minimal client for :func:`serve_models`.

- `health(self) -> 'dict[str, Any]'`
- `models(self) -> 'list[dict[str, Any]]'`
- `describe(self, name: 'str') -> 'dict[str, Any]'`
- `predict(self, name: 'str', instances: 'Sequence[Mapping[str, Any]]') -> 'list[dict[str, Any]]'`

### `datakern.ml.ModelPackage` (clase)

ModelPackage(name: 'str', version: 'str', model: 'Model', contract: 'InferenceContract', transform: 'tuple[tuple[str, Expr], ...]' = (), passthrough: 'tuple[str, ...]' = (), environment: 'dict[str, Any]' = <factory>, lineage: 'dict[str, Any]' = <factory>, metadata: 'dict[str, Any]' = <factory>, flavor: 'str' = 'state')

- `build(cls, name: 'str', version: 'str', model: 'Model', contract: 'InferenceContract', *, transform: 'Mapping[str, Expr] | Sequence[tuple[str, Expr]] | None' = None, passthrough: 'Iterable[str]' = (), packages: 'Iterable[str]' = (), run: 'RunRecord | Any' = None, metadata: 'Mapping[str, Any] | None' = None, flavor: 'str | None' = None) -> 'ModelPackage'`: Package ``model``; ``packages`` are the dependencies to pin, ``run`` its training run.
- `fingerprint` *(propiedad)*
- `ref` *(propiedad)*
- `describe(self) -> 'dict[str, Any]'`
- `to_bytes(self) -> 'bytes'`
- `save(self, path: 'str | Path') -> 'Path'`
- `load(cls, path: 'str | Path', **kwargs: 'Any') -> 'ModelPackage'`
- `from_bytes(cls, data: 'bytes', *, allow_pickle: 'bool' = False, allowed_modules: 'Iterable[str]' = ()) -> 'ModelPackage'`: Load and verify a package.
- `check_environment(self, *, strict: 'bool' = False) -> 'list[str]'`: Differences between the recorded environment and this interpreter.
- `features(self, rows: 'Sequence[Mapping[str, Any]]') -> 'list[dict[str, Any]]'`: Apply the input transformation (identity when there is none).
- `predict(self, rows: 'Any') -> 'list[dict[str, Any]]'`: Input contract → transformation → model → output contract.

### `datakern.ml.ModelRegistry` (clase)

Read-only view of the registry at ``rev``.

- `entries(self, name: 'str | None' = None) -> 'list[dict[str, Any]]'`
- `names(self) -> 'list[str]'`
- `versions(self, name: 'str') -> 'list[str]'`
- `entry(self, name: 'str', version: 'str') -> 'dict[str, Any]'`
- `production(self, name: 'str') -> 'dict[str, Any] | None'`
- `resolve(self, name: 'str', version: 'str | None' = None, stage: 'str | None' = None) -> 'dict[str, Any]'`: Pick an entry by version, or by stage (default: production, else latest staging).
- `load(self, name: 'str', version: 'str | None' = None, *, stage: 'str | None' = None, allow_pickle: 'bool' = False, allowed_modules: 'Iterable[str]' = ()) -> 'ModelPackage'`
- `report(self, name: 'str', version: 'str') -> 'ValidationReport'`

### `datakern.ml.NoDegradation` (clase)

The candidate is not statistically worse than the champion by more than ``tolerance``.

- `run(self, ctx: 'EvalContext') -> 'CheckResult'`

### `datakern.ml.PRODUCTION` (constante)

`'production'`

### `datakern.ml.PageHinkley` (clase)

Online change detector for an increase in the mean of a stream (e.g. errors).

- `reset(self) -> 'None'`
- `update(self, x: 'float') -> 'bool'`

### `datakern.ml.Predictor` (clase)

Thread-safe serving wrapper around a model package.

- `name` *(propiedad)*
- `predict(self, rows: 'Any') -> 'list[dict[str, Any]]'`
- `report_outcome(self, error: 'float') -> 'dict[str, Any] | None'`: Feed a realized error (once the label is known) to the concept-drift detector.
- `stats(self) -> 'dict[str, Any]'`
- `describe(self) -> 'dict[str, Any]'`

### `datakern.ml.Run` (clase)

A training run; use it as a context manager.

- `run_id` *(propiedad)*
- `params` *(propiedad)*
- `metrics` *(propiedad)*
- `rng(self) -> 'random.Random'`: The run's random generator, seeded with its seed (0 when none was given).
- `log_param(self, name: 'str', value: 'Any') -> 'None'`
- `log_params(self, params: 'Mapping[str, Any]') -> 'None'`
- `log_metric(self, name: 'str', value: 'float', *, step: 'int | None' = None) -> 'None'`
- `log_metrics(self, metrics: 'Mapping[str, float]', *, step: 'int | None' = None) -> 'None'`
- `set_tag(self, name: 'str', value: 'Any') -> 'None'`
- `log_code(self, fn: 'Callable[..., Any]') -> 'None'`
- `use_dataset(self, name: 'str', rev: 'str' = 'HEAD') -> 'list[dict[str, Any]]'`: Read a dataset and record its exact snapshot as an input of this run.
- `use_features(self, snapshot: 'Any', partition: 'str | None' = None) -> 'list[dict[str, Any]]'`: Use a frozen feature snapshot (or one partition) and record it as an input.
- `log_artifact(self, name: 'str', data: 'bytes | Any') -> 'str'`: Store a small artifact (bytes, or JSON data) and return its SHA-256.
- `finish(self, status: 'str' = 'completed', error: 'str | None' = None) -> 'Any'`

### `datakern.ml.RunRecord` (clase)

RunRecord(run_id: 'str', experiment: 'str', status: 'str' = 'running', params: 'dict[str, Any]' = <factory>, metrics: 'dict[str, float]' = <factory>, history: 'dict[str, list[list[float]]]' = <factory>, inputs: 'list[dict[str, Any]]' = <factory>, environment: 'dict[str, Any]' = <factory>, code: 'dict[str, str] | None' = None, tags: 'dict[str, Any]' = <factory>, artifacts: 'dict[str, str]' = <factory>, seed: 'int | None' = None, started_at: 'float' = 0.0, ended_at: 'float | None' = None, error: 'str | None' = None, author: 'str | None' = None)

- `params_fingerprint` *(propiedad)*
- `duration_s` *(propiedad)*
- `to_row(self) -> 'dict[str, Any]'`
- `from_row(cls, row: 'Mapping[str, Any]') -> 'RunRecord'`
- `lineage(self) -> 'dict[str, Any]'`: What a model package records about the run that produced it.

### `datakern.ml.STAGING` (constante)

`'staging'`

### `datakern.ml.StreamScorer` (clase)

Score events one by one (or in micro-batches) as they arrive.

- `process(self, events: 'Iterable[Mapping[str, Any]]') -> 'Iterator[dict[str, Any]]'`
- `aprocess(self, events: 'AsyncIterator[Mapping[str, Any]]') -> 'AsyncIterator[dict[str, Any]]'`
- `run(self, inbox: 'asyncio.Queue[Any]', outbox: 'asyncio.Queue[Any] | None' = None) -> 'int'`: Consume ``inbox`` until a ``None`` sentinel; put predictions on ``outbox``. Returns the count.

### `datakern.ml.SweepResult` (clase)

SweepResult(experiment: 'str', objective: 'str', mode: 'str', runs: 'list[RunRecord]')

- `completed` *(propiedad)*
- `best` *(propiedad)*
- `table(self) -> 'list[dict[str, Any]]'`

### `datakern.ml.Uniform` (clase)

Uniform(low: 'float', high: 'float')

- `sample(self, rng: 'random.Random') -> 'float'`

### `datakern.ml.ValidationReport` (clase)

ValidationReport(subject: 'str | None', results: 'list[CheckResult]', created_at: 'float' = 0.0)

- `passed` *(propiedad)*
- `failures` *(propiedad)*
- `fingerprint` *(propiedad)*
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'ValidationReport'`
- `summary(self) -> 'str'`
- `raise_for_failures(self) -> 'ValidationReport'`

### `datakern.ml.ValidationSuite` (clase)

ValidationSuite(label: 'str', checks: 'Sequence[Check]', score: 'str' = 'score')

- `run(self, candidate: 'Predicts', data: 'Rows', *, champion: 'Predicts | None' = None, reference: 'Rows | None' = None, current: 'Rows | None' = None) -> 'ValidationReport'`: Run every check. ``data`` is the labeled holdout; ``reference`` the training inputs and ``current`` recent (optionally labeled) inputs.

### `datakern.ml.batch_predict(predictor: 'Predictor | ModelPackage', rows: 'Iterable[Mapping[str, Any]] | Any', *, chunk_size: 'int' = 1000) -> 'Iterator[dict[str, Any]]'`

Score ``rows`` (any iterable, or a ``LazyFrame``) in chunks; yields output rows in order.

### `datakern.ml.best_run(runs: 'Iterable[RunRecord]', objective: 'str', mode: 'str' = 'max') -> 'RunRecord'`

### `datakern.ml.capture_environment(packages: 'Iterable[str]' = ()) -> 'dict[str, Any]'`

Interpreter, platform and the installed versions of ``packages`` (None when absent).

### `datakern.ml.grid(space: 'Mapping[str, Sequence[Any]]') -> 'list[dict[str, Any]]'`

Every combination, in a deterministic order (keys sorted, values as given).

### `datakern.ml.ks_2samp(a: 'Sequence[float]', b: 'Sequence[float]') -> 'tuple[float, float]'`

Two-sample Kolmogorov-Smirnov statistic and asymptotic two-sided p-value.

### `datakern.ml.psi(reference: 'Sequence[Any]', current: 'Sequence[Any]', *, bins: 'int' = 10, eps: 'float' = 0.0001) -> 'float'`

Population stability index of ``current`` against ``reference``.

### `datakern.ml.random_search(space: 'Mapping[str, Any]', n: 'int', *, seed: 'int' = 0) -> 'list[dict[str, Any]]'`

``n`` deterministic samples; a list is a choice, otherwise a distribution.

### `datakern.ml.score(metric: 'str', y: 'Sequence[Any]', s: 'Sequence[Any]') -> 'float'`

### `datakern.ml.serve_models(predictors: 'Predictor | Iterable[Predictor]', host: 'str' = '127.0.0.1', port: 'int' = 0, *, secret: 'bytes', policy: 'Any' = None) -> 'ThreadingHTTPServer'`

Start a token-authenticated model server in a background thread.

### `datakern.ml.train_test_split(rows: 'Sequence[Mapping[str, Any]]', test_fraction: 'float' = 0.25, *, seed: 'int' = 0) -> 'tuple[list[dict[str, Any]], list[dict[str, Any]]]'`

Deterministic shuffled split (use feature snapshots for entity-stable splits).

### `datakern.ml.verify_package(data: 'bytes') -> 'dict[str, Any]'`

Verify a package's integrity without loading its model; returns its manifest.

## `datakern.roles` — Gobernanza: roles, permisos, tokens y workspaces

Governance (RBAC) and role-specific workspaces.

### `datakern.roles.DEFAULT_GRANTS` (constante)

| Clave | Valor |
| :--- | :--- |
| `data_analyst` | `compute:interactive`, `data:read`, `deploy:reporting`, `feature:snapshot`, `metric:define`, `model:invoke`, `schema:read`, `state:branch`, `state:commit`, `telemetry:read`, `view:derive` |
| `data_engineer` | `compute:distributed`, `compute:interactive`, `compute:serverless`, `contract:create`, `contract:mutate`, `data:read`, `data:write`, `ddl:manage`, `deploy:ingestion`, `feature:snapshot`, `metric:define`, `model:invoke`, `schema:read`, `state:branch`, `state:commit`, `telemetry:read` |
| `data_scientist` | `compute:interactive`, `compute:serverless`, `contract:register_inference`, `data:read`, `feature:snapshot`, `model:invoke`, `model:register_staging`, `model:train`, `model:tune`, `schema:read`, `state:branch`, `state:commit`, `telemetry:read` |
| `platform_admin` | `audit:read`, `compute:distributed`, `compute:interactive`, `compute:serverless`, `contract:create`, `contract:mutate`, `contract:register_inference`, `data:read`, `data:write`, `ddl:manage`, `deploy:ingestion`, `deploy:production`, `deploy:reporting`, `deploy:rollback`, `feature:snapshot`, `metric:define`, `model:invoke`, `model:register_staging`, `model:train`, `model:tune`, `policy:manage`, `quota:manage`, `schema:read`, `state:branch`, `state:commit`, `telemetry:read`, `view:derive` |

### `datakern.roles.DataAnalystWorkspace` (clase)

Every operation checks the principal's permissions before touching state.

- `profile(self, name: 'str', rev: 'str' = 'HEAD') -> 'dict[str, Any]'`: Row count, schema and per-column statistics, without reading the data.
- `derive_view(self, source: 'str', *, rev: 'str' = 'HEAD', where: 'Callable[[Mapping[str, Any]], bool] | None' = None, select: 'Iterable[str] | None' = None, group_by: 'Iterable[str] | None' = None, aggregations: 'Mapping[str, Aggregation] | None' = None) -> 'Records'`
- `publish_view(self, name: 'str', rows: 'Records', *, source: 'str', message: 'str | None' = None) -> 'Commit'`: Commit a derived view, recording its source in the commit metadata.
- `lazy(self, name: 'str', rev: 'str' = 'HEAD') -> 'LazyFrame'`: A lazy query over dataset ``name``, pinned to its snapshot at ``rev``.
- `metrics(self, rev: 'str' = 'HEAD') -> 'MetricRegistry'`: The metric registry stored in the repository at ``rev``.
- `define_metrics(self, definitions: 'MetricRegistry | str | Path', *, message: 'str | None' = None) -> 'Commit'`: Merge metric definitions into the repository's registry and commit it.
- `compute_metric(self, name: 'str', *, by: 'Iterable[str]' = (), rev: 'str' = 'HEAD', version: 'str | None' = None) -> 'MetricResult'`: Compute a registered metric from the definitions and data at ``rev``.
- `publish_metric(self, result: 'MetricResult', *, name: 'str | None' = None, message: 'str | None' = None) -> 'Commit'`: Commit a metric result as a dataset, with its full lineage in the commit metadata.

### `datakern.roles.DataEngineerWorkspace` (clase)

Every operation checks the principal's permissions before touching state.

- `define_contract(self, contract_id: 'str', version: 'str', fields: 'Iterable[Field | Mapping[str, Any]]', *, strict: 'bool' = True, dataset_name: 'str | None' = None, description: 'str | None' = None) -> 'Contract'`
- `evolve_contract(self, contract: 'Contract', version: 'str', **changes: 'Any') -> 'Contract'`
- `ingest(self, name: 'str', data: 'Any', contract: 'Contract', *, upstream_sources: 'Iterable[str]' = (), message: 'str | None' = None) -> 'IngestResult'`: Validate ``data`` against ``contract``, certify it and commit it as ``name``.

### `datakern.roles.DataScientistWorkspace` (clase)

Every operation checks the principal's permissions before touching state.

- `experiment(self, name: 'str', start: 'str' = 'HEAD', *, checkout: 'bool' = True) -> 'str'`: Fork an isolated experiment branch ``exp/<name>`` from ``start``.
- `training_data(self, name: 'str', rev: 'str' = 'HEAD') -> 'Records'`
- `register_inference_contract(self, model_name: 'str', model_version: 'str', *, input: 'Contract', output: 'Contract') -> 'InferenceContract'`
- `log_experiment(self, name: 'str', *, params: 'Mapping[str, Any]', metrics: 'Mapping[str, float]', message: 'str | None' = None) -> 'Commit'`: Record an experiment's hyper-parameters and metrics as dataset ``experiment_<name>``.
- `experiment_results(self, name: 'str', rev: 'str' = 'HEAD') -> 'dict[str, Any]'`: The recorded row of experiment ``name`` at ``rev``.
- `start_run(self, experiment: 'str', *, params: 'Mapping[str, Any] | None' = None, packages: 'Iterable[str]' = (), seed: 'int | None' = None, tags: 'Mapping[str, Any] | None' = None) -> 'Run'`: Open a tracked training run; use it as a context manager.
- `sweep(self, experiment: 'str', train: 'Callable[[Run], Mapping[str, float] | None]', configs: 'Sequence[Mapping[str, Any]]', *, objective: 'str', mode: 'str' = 'max', packages: 'Iterable[str]' = (), seed: 'int' = 0) -> 'SweepResult'`: Run ``train(run)`` once per configuration, each as its own tracked run.
- `runs(self, experiment: 'str', rev: 'str' = 'HEAD') -> 'list[RunRecord]'`: Every recorded run of ``experiment`` at ``rev`` (oldest first).
- `run(self, experiment: 'str', run_id: 'str', rev: 'str' = 'HEAD') -> 'RunRecord'`
- `artifact(self, experiment: 'str', run_id: 'str', name: 'str', rev: 'str' = 'HEAD') -> 'bytes'`: Bytes of an artifact logged by a run (verified against its SHA-256).
- `best_run(self, experiment: 'str', objective: 'str', mode: 'str' = 'max', rev: 'str' = 'HEAD') -> 'RunRecord'`
- `validate_model(self, package: 'ModelPackage', suite: 'ValidationSuite', data: 'Records', *, champion: 'ModelPackage | str | None' = 'production', champion_rev: 'str' = 'main', allowed_modules: 'tuple[str, ...]' = (), reference: 'Records | None' = None, current: 'Records | None' = None) -> 'ValidationReport'`: Run the validation gate on ``package``.
- `register_model(self, package: 'ModelPackage', report: 'ValidationReport', *, message: 'str | None' = None) -> 'Commit'`: Register ``package`` in ``staging`` on the current experiment branch.

### `datakern.roles.InferenceContract` (clase)

Binds a model version to the contracts of its inputs and outputs.

- `fingerprint` *(propiedad)*
- `validate_input(self, data: 'Any') -> 'Records'`
- `validate_output(self, data: 'Any') -> 'Records'`
- `to_dict(self) -> 'dict[str, Any]'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'InferenceContract'`

### `datakern.roles.IngestResult` (clase)

IngestResult(commit: 'Commit', manifest: 'Manifest')

### `datakern.roles.InvalidTokenError` (excepción)

A token is malformed, forged, expired or for another audience.

### `datakern.roles.Permission` (clase)

str(object='') -> str str(bytes_or_buffer[, encoding[, errors]]) -> str

### `datakern.roles.PlatformAdminWorkspace` (clase)

Every operation checks the principal's permissions before touching state.

- `promote(self, source: 'str', target: 'str' = 'main', *, require_manifests: 'bool' = False, reason: 'str | None' = None) -> 'str'`: Fast-forward ``target`` (production) to ``source``.
- `rollback(self, to: 'str' = 'HEAD~1', *, branch: 'str' = 'main', reason: 'str | None' = None) -> 'str'`
- `promote_model(self, name: 'str', version: 'str', *, source: 'str', target: 'str' = 'main', reason: 'str | None' = None) -> 'Commit'`: Make a staged, validated ``name@version`` from ``source`` the production version on ``target``.
- `rollback_model(self, name: 'str', *, target: 'str' = 'main', to_version: 'str | None' = None, reason: 'str | None' = None) -> 'Commit'`: Restore the previous (or a given archived) production version of ``name`` on ``target``.
- `audit_log(self, *, verify: 'bool' = True, anchor: 'tuple[int, str] | None' = None) -> 'list[dict[str, Any]]'`
- `audit_head(self) -> 'tuple[int, str]'`: Anchor of the audit log to store outside the repository (see ``Repository.audit_head``).

### `datakern.roles.Policy` (clase)

Immutable mapping of roles to granted permissions.

- `default(cls) -> 'Policy'`
- `from_dict(cls, data: 'Mapping[str, Any]') -> 'Policy'`: Build from ``{"roles": {role: {"permissions": [...]}}}`` or ``{role: [...]}``.
- `from_yaml(cls, path: 'str | Path') -> 'Policy'`
- `permissions_for(self, principal: 'Principal') -> 'frozenset[Permission]'`
- `allows(self, principal: 'Principal | None', permission: 'Permission | str') -> 'bool'`
- `check(self, principal: 'Principal | None', permission: 'Permission | str') -> 'None'`
- `is_protected(self, branch: 'str | None') -> 'bool'`
- `to_dict(self) -> 'dict[str, Any]'`

### `datakern.roles.Principal` (clase)

An identity acting on the platform.

### `datakern.roles.Role` (clase)

str(object='') -> str str(bytes_or_buffer[, encoding[, errors]]) -> str

### `datakern.roles.RoleWorkspace` (clase)

Every operation checks the principal's permissions before touching state.

- `can(self, permission: 'Permission | str') -> 'bool'`
- `datasets(self, rev: 'str' = 'HEAD') -> 'list[str]'`
- `describe(self, name: 'str', rev: 'str' = 'HEAD') -> 'Schema'`
- `read(self, name: 'str', rev: 'str' = 'HEAD') -> 'Records'`
- `branch(self, name: 'str', start: 'str' = 'HEAD', *, checkout: 'bool' = False) -> 'str'`
- `checkout(self, rev: 'str') -> 'None'`
- `snapshot_features(self, feature_set: 'FeatureSet', *, rev: 'str' = 'HEAD', split: 'Split | None' = None, sample: 'float | None' = None, sample_seed: 'int' = 0, message: 'str | None' = None) -> 'tuple[Commit, FeatureSnapshot]'`: Freeze ``feature_set`` from its source at ``rev`` and commit the partitions.
- `models(self, rev: 'str' = 'HEAD') -> 'ModelRegistry'`: The model registry at ``rev``.
- `load_model(self, name: 'str', version: 'str | None' = None, *, stage: 'str | None' = None, rev: 'str' = 'main', allowed_modules: 'tuple[str, ...]' = (), allow_pickle: 'bool' = False) -> 'ModelPackage'`: Load a registered package (default: the production version on ``main``), hash-verified.
- `score_batch(self, model: 'ModelPackage | Predictor', dataset: 'str', *, rev: 'str' = 'HEAD', output: 'str | None' = None, chunk_size: 'int' = 1000, message: 'str | None' = None) -> 'Commit'`: Batch inference over ``dataset@rev``; commits ``predictions.<model>`` with its lineage.

### `datakern.roles.acting_as(principal: 'Principal', *, policy: 'Policy | None' = None) -> 'Iterator[Principal]'`

Run a block on behalf of ``principal`` (thread- and asyncio-safe).

### `datakern.roles.active_policy() -> 'Policy'`

### `datakern.roles.current_principal() -> 'Principal | None'`

### `datakern.roles.derive(records: 'Records', *, where: 'Callable[[Mapping[str, Any]], bool] | None' = None, select: 'Iterable[str] | None' = None, group_by: 'Iterable[str] | None' = None, aggregations: 'Mapping[str, Aggregation] | None' = None) -> 'Records'`

Pure function: filter → (group + aggregate | project). Nulls are skipped in aggregates.

### `datakern.roles.generate_secret() -> 'bytes'`

### `datakern.roles.issue_token(principal: 'Principal', secret: 'bytes', *, ttl_s: 'float' = 3600, audience: 'str | None' = None, now: 'float | None' = None) -> 'str'`

### `datakern.roles.requires(*permissions: 'Permission | str') -> 'Callable[[F], F]'`

Decorator: the ambient principal must hold every listed permission.

### `datakern.roles.verify_token(token: 'str', secret: 'bytes', *, audience: 'str | None' = None, now: 'float | None' = None) -> 'Principal'`

Return the token's principal or raise :class:`InvalidTokenError`.

## `datakern.deploy` — Cómputo híbrido: proceso, contenedor, serverless

Hybrid infrastructure: local, process, container and serverless compute targets.

### `datakern.deploy.CallableRef` (clase)

CallableRef(module: 'str', qualname: 'str', root: 'str | None' = None)

- `to_dict(self) -> 'dict[str, str]'`

### `datakern.deploy.ComputeKind` (clase)

str(object='') -> str str(bytes_or_buffer[, encoding[, errors]]) -> str

### `datakern.deploy.ContainerTarget` (clase)

- `available(runtime: 'str' = 'docker') -> 'bool'`
- `describe(self) -> 'dict[str, Any]'`

### `datakern.deploy.HttpServerlessProvider` (clase)

POSTs invocations to ``{base_url}/invoke/{function_name}``.

- `invoke(self, function_name: 'str', request: 'dict[str, Any]') -> 'dict[str, Any]'`

### `datakern.deploy.HybridExecutor` (clase)

- `place(self, node: 'Node') -> 'tuple[str, tuple[str, ...]]'`: Return ``(target_name, reasons)`` for ``node`` without running it.
- `submit_node(self, node: 'Node', kwargs: 'Mapping[str, Any]') -> 'Future[TaskOutcome]'`
- `submit(self, fn: 'Callable[..., Any]', kwargs: 'Mapping[str, Any]') -> 'Future[Any]'`
- `shutdown(self) -> 'None'`

### `datakern.deploy.LocalServerlessProvider` (clase)

In-process FaaS emulator.

- `active_instances(self, function_name: 'str | None' = None) -> 'int'`
- `invoke(self, function_name: 'str', request: 'dict[str, Any]') -> 'dict[str, Any]'`
- `shutdown(self) -> 'None'`

### `datakern.deploy.ProcessTarget` (clase)

Run tasks in a fresh interpreter (``kind="container"`` semantics without a runtime).

### `datakern.deploy.ResourceProfile` (clase)

ResourceProfile(gpu: 'bool' = False, memory_mb: 'int' = 512, expected_duration_s: 'float' = 1.0, stateful: 'bool' = False, streaming: 'bool' = False, invocations_per_hour: 'float' = 1.0, latency_sensitive: 'bool' = False)

- `from_resources(cls, resources: 'Mapping[str, Any]') -> 'ResourceProfile | None'`: Profile from a node's ``resources``; ``None`` if it declares no profile keys.

### `datakern.deploy.RoutingDecision` (clase)

RoutingDecision(kind: 'ComputeKind', reasons: 'tuple[str, ...]')

### `datakern.deploy.ServerlessTarget` (clase)

- `describe(self) -> 'dict[str, Any]'`
- `run(self, fn: 'Callable[..., Any]', kwargs: 'Mapping[str, Any]', codec: 'str' = 'json') -> 'TaskOutcome'`

### `datakern.deploy.TaskOutcome` (clase)

TaskOutcome(value: 'Any', duration_s: 'float', placement: 'dict[str, Any]' = <factory>)

### `datakern.deploy.callable_ref(fn: 'Callable[..., Any]') -> 'CallableRef'`

Importable reference to ``fn``; raises :class:`NotReferenceableError`.

### `datakern.deploy.handle(event: 'Mapping[str, Any]', *, allowed_modules: 'Sequence[str] | None' = None) -> 'dict[str, Any]'`

Execute one invocation. Never raises: errors are returned in the response.

### `datakern.deploy.lambda_handler(event: 'Mapping[str, Any]', context: 'Any' = None) -> 'dict[str, Any]'`

AWS Lambda entry point (allowlist from ``DATAKERN_ALLOWED_MODULES``).

### `datakern.deploy.route(profile: 'ResourceProfile') -> 'RoutingDecision'`

### `datakern.deploy.serve_gateway(host: 'str' = '127.0.0.1', port: 'int' = 0, *, secret: 'bytes', allowed_modules: 'Sequence[str]', policy: 'Any' = None) -> 'ThreadingHTTPServer'`

Start a token-authenticated HTTP gateway in a background thread.

## `datakern.telemetry` — Telemetría en tiempo real

Real-time telemetry: ring buffers, frame serializers and the WebSocket server.

### `datakern.telemetry.Frame` (clase)

Frame(kind: 'int', seq: 'int', timestamp_ns: 'int', payload: 'bytes')

### `datakern.telemetry.KIND_EVENT` (constante)

`1`

### `datakern.telemetry.RingBuffer` (clase)

Abstract base class for generic types.

- `push(self, item: 'T') -> 'int'`: Append ``item`` and return its sequence number (O(1), non-blocking).
- `push_with(self, make: 'Callable[[int], T]') -> 'int'`: Build the item from its sequence number atomically, then append it.
- `next_seq` *(propiedad)*
- `read_since(self, seq: 'int') -> 'tuple[list[T], int, int]'`: Items with sequence ``>= seq``.
- `latest(self, n: 'int' = 1) -> 'list[T]'`

### `datakern.telemetry.Subscription` (clase)

- `poll(self) -> 'list[bytes]'`
- `stats(self) -> 'dict[str, Any]'`

### `datakern.telemetry.TELEMETRY_AUDIENCE` (constante)

`'datakern-telemetry'`

### `datakern.telemetry.TelemetryServer` (clase)

- `register(self, stream: 'TelemetryStream') -> 'TelemetryStream'`
- `stats(self) -> 'dict[str, int]'`: Connected clients and cumulative frames sent / dropped across all clients.
- `url` *(propiedad)*
- `serve(self) -> 'None'`: Serve until :meth:`stop` is called (run inside your own event loop).
- `start(self, timeout_s: 'float' = 10.0) -> 'TelemetryServer'`: Start serving in a daemon thread; ``port=0`` picks a free port (see :attr:`url`).
- `stop(self, timeout_s: 'float' = 10.0) -> 'None'`

### `datakern.telemetry.TelemetryStream` (clase)

- `emit(self, payload: 'bytes', *, kind: 'int' = 0) -> 'int'`: Record a binary payload; returns its sequence number. Never blocks on I/O.
- `emit_event(self, event: 'str', **fields: 'Any') -> 'int'`: Record a JSON lifecycle event (frame kind :data:`KIND_EVENT`). Never blocks on I/O.
- `subscribe(self, from_seq: 'int | None' = None) -> 'Subscription'`

### `datakern.telemetry.decode_frame(data: 'bytes') -> 'Frame'`

### `datakern.telemetry.encode_event(event: 'str', **fields: 'Any') -> 'str'`

JSON text frame for lifecycle events.

### `datakern.telemetry.encode_frame(kind: 'int', seq: 'int', payload: 'bytes', *, timestamp_ns: 'int | None' = None) -> 'bytes'`
