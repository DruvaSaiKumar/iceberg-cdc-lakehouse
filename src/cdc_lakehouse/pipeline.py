"""Runs landing files through bronze, silver and gold.

    python -m cdc_lakehouse.pipeline --landing data/landing --lake data/lake
    python -m cdc_lakehouse.pipeline --landing data/landing --lake data/lake --reload 4

Each batch file is landed in bronze, collapsed, staged on an audit branch of silver, audited and
published, and then the gold months it touched are rebuilt. A failed audit stops the run and
leaves the branch in place to look at. Each step records progress in its own table's properties,
in the same commit as its data, so a rerun after any failure carries on from where it stopped.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

from pyiceberg.catalog import Catalog

from cdc_lakehouse import bronze, gold, silver, wap
from cdc_lakehouse.catalog import open_catalog
from cdc_lakehouse.tables import BRONZE, GOLD, SILVER, create_tables


class AuditFailed(Exception):
    def __init__(self, batch_id: int, branch: str, problems: list[str]):
        self.batch_id, self.branch, self.problems = batch_id, branch, problems
        lines = "\n".join(f"  - {p}" for p in problems)
        super().__init__(
            f"batch {batch_id} failed audit; main is unchanged and the staged data is on "
            f"branch {branch}\n{lines}"
        )


@dataclass
class BatchReport:
    batch_id: int
    landed: int = 0
    replayed: int = 0
    duplicates: int = 0
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    rows: int = 0
    new_columns: list[str] = field(default_factory=list)

    def __str__(self) -> str:
        landed = f"{self.landed} events landed" if self.landed else "already in bronze"
        line = (
            f"batch {self.batch_id}: {landed}, {self.replayed} replayed and {self.duplicates} "
            f"duplicate skipped -> {self.inserted} new, {self.updated} updated, "
            f"{self.deleted} deleted; silver has {self.rows} rows"
        )
        if self.new_columns:
            line += f"; new column {', '.join(self.new_columns)}"
        return line


def batch_files(landing: Path) -> dict[int, Path]:
    return {int(p.stem.split("-")[1]): p for p in landing.glob("orders-*.jsonl")}


def apply_to_silver(catalog: Catalog, batch_id: int) -> BatchReport:
    table = catalog.load_table(SILVER)
    changes = bronze.read_batch(catalog.load_table(BRONZE), batch_id)
    collapsed = silver.collapse(changes, silver.high_water(table))
    added = silver.evolve_schema(table, collapsed, batch_id)
    staged = silver.stage(table, collapsed, batch_id)

    problems = silver.audit(table, staged)
    if problems:
        raise AuditFailed(batch_id, staged.branch, problems)

    wap.publish(
        table,
        staged.branch,
        staged.base_snapshot_id,
        staged.head_snapshot_id,
        {silver.LAST_APPLIED: str(batch_id), silver.HIGH_WATER_LSN: str(collapsed.max_lsn)},
    )
    return BatchReport(
        batch_id=batch_id,
        replayed=collapsed.replayed,
        duplicates=collapsed.duplicates,
        inserted=staged.inserted,
        updated=staged.updated,
        deleted=staged.deleted,
        rows=staged.expected_rows,
        new_columns=added,
    )


def refresh_gold(catalog: Catalog) -> int:
    """Bring gold up to whatever silver has applied, using bronze to find the months touched."""
    through = silver.last_applied(catalog.load_table(SILVER))
    start = gold.last_refreshed(catalog.load_table(GOLD)) + 1
    if start > through:
        return 0
    bronze_table = catalog.load_table(BRONZE)
    months = set()
    for batch_id in range(start, through + 1):
        months |= gold.months_touched(bronze.read_batch(bronze_table, batch_id))
    return gold.refresh(catalog, months, through)


def run(
    catalog: Catalog,
    landing: Path,
    reload: Iterable[int] = (),
    on_batch: Callable[[BatchReport], None] | None = None,
) -> list[BatchReport]:
    create_tables(catalog)
    files = batch_files(landing)
    bronze_table = catalog.load_table(BRONZE)
    applied = silver.last_applied(catalog.load_table(SILVER))

    for batch_id in sorted(set(reload)):
        events = bronze.read_landing_file(files[batch_id])
        bronze.replace(bronze_table, batch_id, events, applied_through=applied)

    refresh_gold(catalog)  # in case the last run died between silver and gold
    reports = []
    for batch_id, path in sorted(files.items()):
        if batch_id <= applied:
            continue
        landed = 0
        if batch_id > bronze.last_landed(bronze_table):
            landed = bronze.land(bronze_table, batch_id, bronze.read_landing_file(path))
        report = apply_to_silver(catalog, batch_id)
        report.landed = landed
        refresh_gold(catalog)
        reports.append(report)
        if on_batch:
            on_batch(report)
    return reports


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--landing", type=Path, default=Path("data/landing"))
    parser.add_argument("--lake", type=Path, default=None, help="default: $LAKE_ROOT or data/lake")
    parser.add_argument(
        "--reload",
        type=int,
        action="append",
        default=[],
        metavar="BATCH",
        help="replace this batch in bronze from its landing file first (after a connector fix)",
    )
    args = parser.parse_args(argv)

    catalog = open_catalog(args.lake)
    try:
        reports = run(catalog, args.landing, args.reload, on_batch=print)
    except AuditFailed as exc:
        print(exc, file=sys.stderr)
        return 1
    if not reports:
        print("nothing new to process")
    return 0


if __name__ == "__main__":
    sys.exit(main())
