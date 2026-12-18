"""``datakern`` command-line interface, built for CI pipelines.

Exit codes: ``0`` success, ``1`` a check failed, ``2`` usage or input error.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from datakern.__version__ import __version__
from datakern.contracts.manifest import Manifest, build_manifest
from datakern.contracts.schema import Contract
from datakern.contracts.validator import validate
from datakern.core.exceptions import (
    ContractDefinitionError,
    DatakernError,
    ManifestIntegrityError,
    RepositoryNotFoundError,
)
from datakern.io import read_table

OK, FAILED, USAGE = 0, 1, 2


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False, default=str))


# --------------------------------------------------------------------------- #
# contracts & manifests
# --------------------------------------------------------------------------- #
def cmd_validate(args: argparse.Namespace) -> int:
    contract = Contract.load(args.contract)
    report = validate(read_table(args.data, contract.schema), contract, max_violations=args.max_violations)
    if args.json:
        _print_json(report.to_dict())
    else:
        print(report.summary(limit=args.max_violations))
    return OK if report.ok else FAILED


def cmd_certify(args: argparse.Namespace) -> int:
    contract = Contract.load(args.contract)
    rows = read_table(args.data, contract.schema)
    report = validate(rows, contract)
    if not report.ok:
        print(report.summary(), file=sys.stderr)
        return FAILED
    upstream = [s for s in (args.upstream or "").split(",") if s]
    manifest = build_manifest(
        rows, contract, upstream_sources=upstream, execution_id=args.execution_id, validate_data=False
    )
    if args.output:
        manifest.save(args.output)
        print(f"{manifest.dataset.name}: {manifest.dataset.hash_sha256} -> {args.output}")
    else:
        print(manifest.to_json())
    return OK


def cmd_verify(args: argparse.Namespace) -> int:
    try:
        manifest = Manifest.load(args.manifest)
        manifest.verify(read_table(args.data, manifest.schema))
    except ManifestIntegrityError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return FAILED
    print(
        f"OK: {args.data} matches {manifest.contract_id}@{manifest.version} ({manifest.dataset.hash_sha256})"
    )
    return OK


def _contract_files(paths: Sequence[str]) -> list[Path]:
    files: list[Path] = []
    for raw in paths:
        p = Path(raw)
        if p.is_dir():
            files.extend(sorted(p.rglob("*.json")))
        else:
            files.append(p)
    return files


def cmd_lint_contracts(args: argparse.Namespace) -> int:
    """Every contract parses, and one (id, version) never has two definitions."""
    errors: list[str] = []
    warnings: list[str] = []
    seen: dict[tuple[str, str], tuple[str, Path]] = {}
    checked = 0
    for file in _contract_files(args.paths):
        try:
            data = json.loads(file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"{file}: unreadable JSON ({exc})")
            continue
        if not isinstance(data, dict) or "contract_id" not in data:
            continue  # not a contract document
        if "manifest_sha256" in data:
            continue  # manifests are checked with `verify`
        checked += 1
        try:
            contract = Contract.from_dict(data)
        except ContractDefinitionError as exc:
            errors.append(f"{file}: {exc}")
            continue
        ident = (contract.contract_id, contract.version)
        previous = seen.get(ident)
        if previous and previous[0] != contract.fingerprint:
            errors.append(
                f"{file}: {contract.contract_id}@{contract.version} conflicts with {previous[1]} "
                "(same version, different definition: bump the version)"
            )
        seen.setdefault(ident, (contract.fingerprint, file))
        if not contract.schema.strict_mode:
            warnings.append(f"{file}: strict_mode is disabled")
        if not contract.schema.fields:
            warnings.append(f"{file}: contract declares no fields")
    for w in warnings:
        print(f"warning: {w}")
    for e in errors:
        print(f"error: {e}")
    print(f"{checked} contract(s) checked, {len(errors)} error(s), {len(warnings)} warning(s)")
    if args.strict and warnings:
        return FAILED
    return FAILED if errors else OK


def cmd_inspect_model(args: argparse.Namespace) -> int:
    """Verify a model package's integrity (without loading its model) and describe it."""
    import zipfile

    from datakern.core.exceptions import PackageIntegrityError
    from datakern.ml.packaging import verify_package

    path = Path(args.package)
    try:
        manifest = verify_package(path.read_bytes())
    except (OSError, PackageIntegrityError) as exc:
        print(f"{path}: INVALID ({exc})")
        return 1
    with zipfile.ZipFile(path) as zf:
        contract = json.loads(zf.read("contract.json"))
        environment = json.loads(zf.read("environment.json"))
        lineage = json.loads(zf.read("lineage.json"))
    summary = {
        "package": f"{manifest['name']}@{manifest['version']}",
        "fingerprint": manifest["fingerprint"],
        "flavor": manifest["flavor"],
        "input": [f["name"] for f in contract["input"]["schema"]["fields"]],
        "output": [f["name"] for f in contract["output"]["schema"]["fields"]],
        "python": environment.get("python"),
        "packages": environment.get("packages", {}),
        "run_id": lineage.get("run_id"),
        "inputs": lineage.get("inputs", []),
    }
    if args.json:
        print(json.dumps(summary, indent=2, sort_keys=True))
    else:
        print(f"{path}: OK {summary['package']} ({summary['flavor']}) {summary['fingerprint'][:16]}")
        for key in ("input", "output", "python", "packages", "run_id", "inputs"):
            print(f"  {key}: {summary[key]}")
    return 0


def cmd_lint_metrics(args: argparse.Namespace) -> int:
    """Every metric document parses, ratios resolve, and no name@version has two definitions."""
    from datakern.analytics.metrics import MetricRegistry, metric_from_dict
    from datakern.core.exceptions import MetricDefinitionError

    files: list[Path] = []
    for raw in args.paths:
        p = Path(raw)
        if p.is_dir():
            files.extend(sorted(f for f in p.rglob("*") if f.suffix in (".yaml", ".yml", ".json")))
        else:
            files.append(p)
    errors: list[str] = []
    documents: list[tuple[Path, list[Any]]] = []
    for file in files:
        try:
            text = file.read_text(encoding="utf-8")
            if file.suffix == ".json":
                data = json.loads(text)
            else:
                import yaml

                data = yaml.safe_load(text)
        except Exception as exc:  # unreadable or malformed document
            errors.append(f"{file}: unreadable ({exc})")
            continue
        if not isinstance(data, dict) or "metrics" not in data:
            continue  # not a metrics document (e.g. a contract)
        if set(data) != {"metrics"} or not isinstance(data["metrics"], list):
            errors.append(f"{file}: a metrics document is {{'metrics': [ ... ]}}")
            continue
        documents.append((file, data["metrics"]))
    registry = MetricRegistry()
    origin: dict[str, Path] = {}
    parsed: list[tuple[Path, Any]] = []
    for file, items in documents:
        for item in items:
            try:
                parsed.append((file, metric_from_dict(item)))
            except MetricDefinitionError as exc:
                errors.append(f"{file}: {exc}")
    for file, metric in sorted(parsed, key=lambda fm: type(fm[1]).__name__ == "RatioMetric"):
        try:
            registry.register(metric)
            origin.setdefault(metric.ref, file)
        except MetricDefinitionError as exc:
            where = origin.get(metric.ref)
            errors.append(f"{file}: {exc}" + (f" (first defined in {where})" if where else ""))
    for e in errors:
        print(f"error: {e}")
    print(f"{len(registry)} metric(s) checked in {len(documents)} document(s), {len(errors)} error(s)")
    return FAILED if errors else OK


# --------------------------------------------------------------------------- #
# repository
# --------------------------------------------------------------------------- #
def _repo(args: argparse.Namespace) -> Any:
    from datakern.state.repository import Repository

    return Repository.discover(args.repo)


def cmd_fsck(args: argparse.Namespace) -> int:
    """Check object integrity and that every embedded manifest matches its data."""
    from datakern._canonical import decode_records

    repo = _repo(args)
    problems = [f"corrupted object {oid}" for oid in repo.verify()]
    checked = set()
    for branch, tip in repo.branches().items():
        for commit in repo.log(tip):
            for name, snap_id in commit.tree.items():
                if snap_id in checked:
                    continue
                checked.add(snap_id)
                try:
                    snap = repo.get_snapshot_by_id(snap_id)
                    if snap.manifest is not None:
                        _, payload = repo._read_object(snap.data_hash, "data")
                        snap.manifest.verify(decode_records(payload))
                except DatakernError as exc:
                    problems.append(f"{branch}:{commit.short_id}:{name}: {exc}")
    for p in problems:
        print(f"error: {p}")
    print(f"{len(checked)} snapshot(s) checked, {len(problems)} problem(s)")
    return FAILED if problems else OK


def cmd_log(args: argparse.Namespace) -> int:
    repo = _repo(args)
    for commit in repo.log(args.rev, limit=args.limit):
        print(f"{commit.short_id}  {commit.timestamp_utc}  {commit.author:<12} {commit.message}")
    return OK


def cmd_runs(args: argparse.Namespace) -> int:
    repo = _repo(args)
    records = repo.runs()
    if args.json:
        _print_json([r.to_dict() for r in records])
        return OK
    for r in records:
        print(
            f"{r.execution_id}  {r.dag_name:<16} {r.status:<9} "
            f"computed={len(r.computed)} cached={len(r.cached)}  {r.started_utc}"
        )
    return OK


# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="datakern", description="datakern data kernel CLI")
    parser.add_argument("--version", action="version", version=f"datakern {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate", help="validate a data file against a contract")
    p.add_argument("contract")
    p.add_argument("data")
    p.add_argument("--max-violations", type=int, default=20)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("certify", help="validate and emit a cryptographic manifest")
    p.add_argument("contract")
    p.add_argument("data")
    p.add_argument("-o", "--output")
    p.add_argument("--upstream", help="comma-separated upstream sources")
    p.add_argument("--execution-id")
    p.set_defaults(func=cmd_certify)

    p = sub.add_parser("verify", help="check a data file against a manifest")
    p.add_argument("manifest")
    p.add_argument("data")
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("lint-contracts", help="lint contract files and directories")
    p.add_argument("paths", nargs="+")
    p.add_argument("--strict", action="store_true", help="treat warnings as errors")
    p.set_defaults(func=cmd_lint_contracts)

    p = sub.add_parser("lint-metrics", help="lint metric definition files and directories")
    p.add_argument("paths", nargs="+")
    p.set_defaults(func=cmd_lint_metrics)

    p = sub.add_parser("inspect-model", help="verify a model package and describe it (never loads the model)")
    p.add_argument("package")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_inspect_model)

    for name, func, helptext in (
        ("fsck", cmd_fsck, "verify repository integrity and manifests"),
        ("log", cmd_log, "show commit history"),
        ("runs", cmd_runs, "list pipeline runs (lineage records)"),
    ):
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--repo", default=".")
        if name == "log":
            p.add_argument("rev", nargs="?", default="HEAD")
            p.add_argument("-n", "--limit", type=int)
        if name == "runs":
            p.add_argument("--json", action="store_true")
        p.set_defaults(func=func)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        code: int = args.func(args)
        return code
    except (ContractDefinitionError, RepositoryNotFoundError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return USAGE
    except ManifestIntegrityError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return FAILED


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
