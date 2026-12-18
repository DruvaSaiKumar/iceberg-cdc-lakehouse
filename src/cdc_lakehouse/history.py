"""Looking back at silver: what each batch did, the table as of any batch, diffs, tags.

python -m cdc_lakehouse.history log
python -m cdc_lakehouse.history diff 6 8
python -m cdc_lakehouse.history tag close-2026-11
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from pyiceberg.table import Table
from pyiceberg.table.snapshots import Snapshot, ancestors_of

from cdc_lakehouse.catalog import open_catalog
from cdc_lakehouse.silver import META_COLUMNS, last_applied
from cdc_lakehouse.tables import GOLD, SILVER


def main_history(table: Table) -> list[Snapshot]:
    """Snapshots on main's lineage, oldest first. Snapshots from audit branches that were never
    published aren't on it."""
    return list(ancestors_of(table.current_snapshot(), table.metadata))[::-1]


def batch_of(snapshot: Snapshot) -> int | None:
    value = snapshot.summary.get("cdc.batch-id") if snapshot.summary else None
    return int(value) if value is not None else None


def as_of_batch(table: Table, batch_id: int) -> Snapshot:
    """Main as it was right after `batch_id` was published.

    A batch that changed nothing (only replays) has no snapshot of its own, so this is the last
    snapshot from that batch or any earlier one.
    """
    if batch_id > last_applied(table):
        raise LookupError(f"batch {batch_id} hasn't been published")
    found = None
    for snap in main_history(table):
        batch = batch_of(snap)
        if batch is None or batch <= batch_id:
            found = snap
        else:
            break
    if found is None:
        raise LookupError(f"nothing on main as of batch {batch_id} (expired?)")
    return found


@dataclass
class Diff:
    added: list[int] = field(default_factory=list)
    removed: list[int] = field(default_factory=list)
    changed: dict[int, dict[str, tuple]] = field(default_factory=dict)  # id -> col -> (old, new)


def diff(table: Table, from_snapshot_id: int, to_snapshot_id: int) -> Diff:
    old = _by_key(table, from_snapshot_id)
    new = _by_key(table, to_snapshot_id)
    out = Diff(added=sorted(new.keys() - old.keys()), removed=sorted(old.keys() - new.keys()))
    for key in sorted(old.keys() & new.keys()):
        columns = (old[key].keys() | new[key].keys()) - set(META_COLUMNS)
        changes = {
            c: (old[key].get(c), new[key].get(c))
            for c in sorted(columns)
            if old[key].get(c) != new[key].get(c)
        }
        if changes:
            out.changed[key] = changes
    return out


def _by_key(table: Table, snapshot_id: int) -> dict[int, dict]:
    rows = table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist()
    return {r["order_id"]: r for r in rows}


def tag(table: Table, name: str, snapshot_id: int | None = None) -> int:
    snapshot_id = snapshot_id or table.current_snapshot().snapshot_id
    table.manage_snapshots().create_tag(snapshot_id, name).commit()
    return snapshot_id


def _print_log(table: Table) -> None:
    print(
        f"{'snapshot':>19}  {'committed (UTC)':19}  {'operation':9}  batch  "
        f"{'+rows':>5}  {'-rows':>5}  {'total':>5}"
    )
    for snap in main_history(table):
        s = snap.summary
        when = datetime.fromtimestamp(snap.timestamp_ms / 1000, UTC)
        batch = batch_of(snap)
        print(
            f"{snap.snapshot_id:>19}  {when:%Y-%m-%d %H:%M:%S}  {s.operation.value:9}  "
            f"{'' if batch is None else batch:>5}  {s.get('added-records') or 0:>5}  "
            f"{s.get('deleted-records') or 0:>5}  {s.get('total-records') or '?':>5}"
        )
    for name, ref in sorted(table.refs().items()):
        if name != "main":
            print(f"{ref.snapshot_ref_type.value} {name} -> {ref.snapshot_id}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="silver.orders history")
    parser.add_argument("--lake", type=Path, default=None)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("log", help="main's snapshots, oldest first, plus branches and tags")
    d = sub.add_parser("diff", help="orders added, removed and changed between two batches")
    d.add_argument("from_batch", type=int)
    d.add_argument("to_batch", type=int)
    t = sub.add_parser("tag", help="tag silver and gold as they are now")
    t.add_argument("name")
    args = parser.parse_args(argv)

    catalog = open_catalog(args.lake)
    table = catalog.load_table(SILVER)
    if args.command == "log":
        _print_log(table)
    elif args.command == "diff":
        a, b = as_of_batch(table, args.from_batch), as_of_batch(table, args.to_batch)
        result = diff(table, a.snapshot_id, b.snapshot_id)
        print(
            f"batch {args.from_batch} -> {args.to_batch}: {len(result.added)} added, "
            f"{len(result.removed)} removed, {len(result.changed)} changed"
        )
        for key, changes in list(result.changed.items())[:10]:
            print(f"  {key}: " + ", ".join(f"{c} {o!s} -> {n!s}" for c, (o, n) in changes.items()))
    elif args.command == "tag":
        for name in (SILVER, GOLD):
            snapshot_id = tag(catalog.load_table(name), args.name)
            print(f"tagged {name} snapshot {snapshot_id} as {args.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
