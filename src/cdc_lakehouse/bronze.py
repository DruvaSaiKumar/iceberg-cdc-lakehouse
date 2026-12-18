"""Landing raw change events in bronze.order_changes.

Bronze keeps events exactly as the connector delivered them, duplicates and replays included,
so there's always a record of what was actually sent. Cleanup happens on the way to silver.

Progress is kept in a table property written in the same commit as the data, so a rerun after a
crash can't land a batch twice. (Snapshot summaries would work too, until compaction adds a
snapshot without them or expiry removes the one that had them.)
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.table import Table

LAST_LANDED = "cdc.last-landed-batch"


def read_landing_file(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def last_landed(table: Table) -> int:
    return int(table.properties.get(LAST_LANDED, 0))


def land(table: Table, batch_id: int, events: list[dict], now: datetime | None = None) -> int:
    """Append a batch. Returns the number of rows written, or 0 if it was already landed."""
    last = last_landed(table)
    if batch_id <= last:
        return 0
    if batch_id != last + 1:
        raise ValueError(f"batch {batch_id} arrived but bronze is at batch {last}")

    rows = _to_arrow(table, batch_id, events, now)
    with table.transaction() as tx:
        tx.append(rows, snapshot_properties={"cdc.batch-id": str(batch_id)})
        tx.set_properties({LAST_LANDED: str(batch_id)})
    return rows.num_rows


def replace(
    table: Table,
    batch_id: int,
    events: list[dict],
    applied_through: int,
    now: datetime | None = None,
) -> int:
    """Swap out a landed batch for a re-extracted one, e.g. after fixing a connector config.

    Only allowed while silver hasn't applied the batch yet. Past that point bronze and silver
    would disagree about what happened.
    """
    if batch_id > last_landed(table):
        raise ValueError(f"batch {batch_id} was never landed, nothing to replace")
    if batch_id <= applied_through:
        raise ValueError(
            f"silver already applied batch {batch_id}; replacing it in bronze now would leave "
            "the two out of sync"
        )
    rows = _to_arrow(table, batch_id, events, now)
    table.overwrite(
        rows,
        overwrite_filter=EqualTo("batch_id", batch_id),
        snapshot_properties={"cdc.batch-id": str(batch_id), "cdc.replaced": "true"},
    )
    return rows.num_rows


def read_batch(table: Table, batch_id: int) -> list[dict]:
    """One batch back out of bronze, row images parsed. Order is not meaningful."""
    # Each batch is its own append, so batch_id min/max stats on the data files prune this to
    # just that batch's files even though bronze isn't partitioned by batch.
    rows = table.scan(row_filter=EqualTo("batch_id", batch_id)).to_arrow().to_pylist()
    return [
        {
            "lsn": r["lsn"],
            "op": r["op"],
            "order_id": r["order_id"],
            "before": json.loads(r["before"]) if r["before"] is not None else None,
            "after": json.loads(r["after"]) if r["after"] is not None else None,
        }
        for r in rows
    ]


def _to_arrow(table: Table, batch_id: int, events: list[dict], now: datetime | None) -> pa.Table:
    ingested_at = now or datetime.now(UTC)
    rows = []
    for e in events:
        image = e["after"] if e["after"] is not None else e["before"]
        rows.append(
            {
                "lsn": e["source"]["lsn"],
                "op": e["op"],
                "order_id": image["order_id"],
                "changed_at": datetime.fromtimestamp(e["source"]["ts_ms"] / 1000, UTC),
                "before": json.dumps(e["before"]) if e["before"] is not None else None,
                "after": json.dumps(e["after"]) if e["after"] is not None else None,
                "batch_id": batch_id,
                "ingested_at": ingested_at,
            }
        )
    return pa.Table.from_pylist(rows, schema=table.schema().as_arrow())
