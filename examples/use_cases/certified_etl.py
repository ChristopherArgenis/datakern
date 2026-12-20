"""Use case 1 — certified ETL with schema-drift rejection, contract evolution and rollback.

A Data Engineer runs a daily ``orders`` ingestion on production (``main``):

1. Day 1 is certified under contract ``cnt_orders@1.0.0`` and committed.
2. Day 2: the upstream system silently renames a column and starts sending
   amounts as strings. The contract rejects the batch and nothing is written.
3. The upstream change is agreed: the contract evolves to ``1.1.0`` (new
   nullable ``channel`` column) and day 2 is ingested under it.
4. Day 3 passes the contract but the amounts are 10x larger (a currency bug).
   ``diff`` raises statistical alerts and the Platform Admin rolls ``main``
   back to day 2 — deterministically, without deleting anything.

Run it::

    PYTHONPATH=src python examples/use_cases/certified_etl.py [workdir]
"""

from __future__ import annotations

import random
import sys
import tempfile
from pathlib import Path
from typing import Any

import datakern as dk
from datakern.contracts.schema import Schema

ENGINEER = dk.Principal("ada", [dk.Role.DATA_ENGINEER])
ADMIN = dk.Principal("root", [dk.Role.PLATFORM_ADMIN])


def orders(day: int, n: int = 300, *, scale: float = 1.0, channel: bool = False) -> list[dict[str, Any]]:
    rng = random.Random(day)
    rows = []
    for i in range(n):
        row: dict[str, Any] = {
            "order_id": f"o{day}-{i:05d}",
            "country": rng.choice(["MX", "US", "CA"]),
            "amount": round(rng.lognormvariate(3.5, 0.4) * scale, 2),
        }
        if channel:
            row["channel"] = rng.choice(["web", "app", None])
        rows.append(row)
    return rows


def main(workdir: str | None = None, *, verbose: bool = True) -> dict[str, Any]:
    say = print if verbose else (lambda *a, **k: None)
    root = Path(workdir or tempfile.mkdtemp(prefix="datakern-etl-"))
    repo = dk.Repository.init(root)
    engineer = dk.DataEngineerWorkspace(repo, ENGINEER)
    admin = dk.PlatformAdminWorkspace(repo, ADMIN)

    v1 = engineer.define_contract(
        "cnt_orders", "1.0.0",
        [
            {"name": "order_id", "type": "string", "unique": True, "pattern": r"o\d+-\d{5}"},
            {"name": "country", "type": "string", "allowed_values": ["MX", "US", "CA"]},
            {"name": "amount", "type": "float64", "min": 0},
        ],
        dataset_name="orders",
    )  # fmt: skip

    # 1. Day 1 ------------------------------------------------------------------
    day1 = engineer.ingest("orders", orders(1), v1, upstream_sources=["erp.orders"])
    say(f"day 1 certified -> {day1.commit.id[:12]} (manifest {day1.manifest.digest[:12]})")

    # 2. Upstream schema drift --------------------------------------------------
    drifted = [
        {"order_id": r["order_id"], "country_code": r["country"], "amount": str(r["amount"])}
        for r in orders(2)
    ]
    head_before = repo.resolve("main")
    try:
        engineer.ingest("orders", drifted, v1, upstream_sources=["erp.orders"])
        drift_rejected = False
        violations: dict[str, int] = {}
    except dk.ContractViolationError as exc:
        drift_rejected = True
        violations = exc.report.counts_by_code() if exc.report is not None else {}
        say(f"day 2 (drifted) rejected: {violations}")
    unchanged = repo.resolve("main") == head_before

    # 3. Contract evolution -----------------------------------------------------
    channel = dk.Field.from_dict(
        {"name": "channel", "type": "string", "nullable": True, "allowed_values": ["web", "app"]}
    )
    v1_1 = engineer.evolve_contract(v1, "1.1.0", schema=Schema((*v1.schema.fields, channel)))
    day2 = engineer.ingest("orders", orders(2, channel=True), v1_1, upstream_sources=["erp.orders"])
    say(f"day 2 certified under {v1_1.contract_id}@{v1_1.version} -> {day2.commit.id[:12]}")

    # 4. Statistical regression and rollback -------------------------------------
    day3 = engineer.ingest(
        "orders", orders(3, channel=True, scale=10.0), v1_1, upstream_sources=["erp.orders"]
    )
    alerts = repo.diff(day2.commit.id, day3.commit.id).alerts()
    say(f"day 3 certified -> {day3.commit.id[:12]}, but diff raised {len(alerts)} alert(s):")
    for alert in alerts:
        say(f"  ! {alert}")
    rolled_back_to = None
    if alerts:
        rolled_back_to = admin.rollback(day2.commit.id, branch="main", reason="amount drift on day 3")
        say(f"admin rolled main back to {rolled_back_to[:12]}")

    restored = repo.read("orders", "main")
    snapshot = repo.snapshot("orders", "main")
    assert snapshot.manifest is not None
    snapshot.manifest.verify(restored)  # the restored data still matches its signed manifest
    say(f"main now serves {len(restored)} certified rows (contract {snapshot.manifest.version})")

    return {
        "root": str(root),
        "drift_rejected": drift_rejected,
        "drift_violations": violations,
        "main_unchanged_after_rejection": unchanged,
        "contract_versions": [v1.version, v1_1.version],
        "alerts": alerts,
        "rolled_back_to": rolled_back_to,
        "day2": day2.commit.id,
        "day3": day3.commit.id,
        "main_rows": len(restored),
        "main_has_channel": "channel" in restored[0],
    }


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
