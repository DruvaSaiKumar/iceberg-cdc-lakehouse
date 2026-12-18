"""Applying change batches to silver.orders.

A batch is first reduced to one final change per order_id (collapse). It's then written to an
audit branch as a single overwrite: every touched order_id is deleted and the surviving versions
appended. audit() checks the branch, and only after that does wap.publish() move main.

That's copy-on-write: each batch rewrites every data file holding a touched order. Fine at this
size. At real volume you'd want merge-on-read (position or equality delete files), which Spark
and Flink write; PyIceberg 0.12 reads them but doesn't write them.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation

import duckdb
import pyarrow as pa
from pyiceberg.expressions import AlwaysFalse, In
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IcebergType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from cdc_lakehouse import wap

LAST_APPLIED = "cdc.last-applied-batch"
HIGH_WATER_LSN = "cdc.high-water-lsn"
META_COLUMNS = ("_lsn", "_batch_id")


class SchemaDrift(Exception):
    """The source sent something that doesn't fit silver and can't be added automatically."""


def last_applied(table: Table) -> int:
    return int(table.properties.get(LAST_APPLIED, 0))


def high_water(table: Table) -> int:
    return int(table.properties.get(HIGH_WATER_LSN, 0))


@dataclass
class Collapsed:
    upserts: dict[int, tuple[int, dict]] = field(default_factory=dict)  # id -> (lsn, after)
    deletes: dict[int, int] = field(default_factory=dict)  # id -> lsn
    replayed: int = 0
    duplicates: int = 0
    max_lsn: int = 0

    @property
    def keys(self) -> list[int]:
        return sorted(self.upserts.keys() | self.deletes.keys())


def collapse(changes: Iterable[dict], high_water: int) -> Collapsed:
    """Reduce a batch to the last change per order.

    Anything at or below the high-water LSN was applied by an earlier batch (the connector
    replays its tail after a restart), so it's skipped. An LSN seen twice is a duplicate
    delivery. Otherwise the highest LSN per order wins, whatever order events arrived in.
    """
    out = Collapsed(max_lsn=high_water)
    latest: dict[int, dict] = {}
    seen: set[int] = set()
    for change in changes:
        lsn = change["lsn"]
        if lsn <= high_water:
            out.replayed += 1
            continue
        if lsn in seen:
            out.duplicates += 1
            continue
        seen.add(lsn)
        current = latest.get(change["order_id"])
        if current is None or lsn > current["lsn"]:
            latest[change["order_id"]] = change

    for order_id, change in latest.items():
        if change["op"] == "d":
            out.deletes[order_id] = change["lsn"]
        else:
            out.upserts[order_id] = (change["lsn"], change["after"])
    out.max_lsn = max(high_water, *seen) if seen else high_water
    return out


_INFERRED = {
    frozenset({str}): StringType(),
    frozenset({int}): LongType(),
    frozenset({float}): DoubleType(),
    frozenset({int, float}): DoubleType(),
    frozenset({bool}): BooleanType(),
}


def new_columns(collapsed: Collapsed, schema: Schema) -> dict[str, IcebergType]:
    """Columns in the incoming row images that silver doesn't have yet, with a type for each.

    A column that has only ever been null is left out until a real value shows up, rather than
    guessing its type from nothing.
    """
    known = {f.name for f in schema.fields}
    types_seen: dict[str, set[type]] = {}
    for _, image in collapsed.upserts.values():
        for name, value in image.items():
            if name in known:
                continue
            types = types_seen.setdefault(name, set())
            if value is not None:
                types.add(type(value))

    columns = {}
    for name, types in types_seen.items():
        if not types:
            continue
        kind = _INFERRED.get(frozenset(types))
        if kind is None:
            found = sorted(t.__name__ for t in types)
            raise SchemaDrift(f"new column {name!r} has values of type {found}; add it by hand")
        columns[name] = kind
    return columns


def evolve_schema(table: Table, collapsed: Collapsed, batch_id: int) -> list[str]:
    """Add any new columns. Only additive changes happen automatically; a changed type is
    caught later by to_arrow() and stops the batch."""
    columns = new_columns(collapsed, table.schema())
    if columns:
        with table.update_schema() as update:
            for name, kind in columns.items():
                update.add_column(name, kind, doc=f"first seen in batch {batch_id}")
                update.move_before(name, "_lsn")
    return list(columns)


def to_arrow(collapsed: Collapsed, schema: Schema, batch_id: int) -> pa.Table:
    fields = [f for f in schema.fields if f.name not in META_COLUMNS]
    rows = []
    for lsn, image in collapsed.upserts.values():
        row = {f.name: _coerce(image.get(f.name), f) for f in fields}
        row["_lsn"] = lsn
        row["_batch_id"] = batch_id
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=schema.as_arrow())


def _coerce(value, f: NestedField):
    if value is None:
        return None
    kind = f.field_type
    try:
        if isinstance(kind, IntegerType | LongType):
            if type(value) is not int:
                raise TypeError
            return value
        if isinstance(kind, DecimalType):
            if not isinstance(value, str | int):  # a float has already lost the exact cents
                raise TypeError
            amount = Decimal(value)
            if amount != amount.quantize(Decimal(1).scaleb(-kind.scale)):
                raise ValueError("too many decimal places")
            if abs(amount) >= Decimal(10) ** (kind.precision - kind.scale):
                raise ValueError("too large")
            return amount
        if isinstance(kind, TimestamptzType):
            ts = datetime.fromisoformat(value)
            if ts.tzinfo is None:
                raise ValueError("no UTC offset")
            return ts
        if isinstance(kind, StringType):
            if not isinstance(value, str):
                raise TypeError
            return value
        if isinstance(kind, DoubleType):
            if type(value) not in (int, float):
                raise TypeError
            return float(value)
        if isinstance(kind, BooleanType):
            if type(value) is not bool:
                raise TypeError
            return value
    except (TypeError, ValueError, InvalidOperation) as exc:
        raise SchemaDrift(f"{f.name}={value!r} doesn't fit {kind}") from exc
    raise SchemaDrift(f"no conversion for {f.name} ({kind})")


STATUSES = ("PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED")
# Where an order can get to from each status. Several steps can happen inside one batch, so
# PLACED -> SHIPPED is fine; DELIVERED -> PAID never is.
REACHABLE = {
    "PLACED": {"PAID", "SHIPPED", "DELIVERED", "CANCELLED"},
    "PAID": {"SHIPPED", "DELIVERED", "CANCELLED"},
    "SHIPPED": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


@dataclass
class Staged:
    batch_id: int
    branch: str
    base_snapshot_id: int
    head_snapshot_id: int
    keys: list[int]
    inserted: int
    updated: int
    deleted: int
    expected_rows: int
    before: pa.Table  # main's (order_id, status) for every touched order


def stage(table: Table, collapsed: Collapsed, batch_id: int) -> Staged:
    branch = wap.branch_name(batch_id)
    base = wap.open_branch(table, branch)
    keys = collapsed.keys

    before = table.scan(
        snapshot_id=base,
        row_filter=In("order_id", keys) if keys else AlwaysFalse(),
        selected_fields=("order_id", "status"),
    ).to_arrow()
    existing = set(before["order_id"].to_pylist())
    inserted = len(collapsed.upserts.keys() - existing)
    deleted = len(collapsed.deletes.keys() & existing)

    if keys:
        with warnings.catch_warnings():
            # PyIceberg warns when the delete half of the overwrite matches nothing, which is
            # just what happens when every order in the batch is new.
            warnings.filterwarnings("ignore", "Delete operation did not match any records")
            table.overwrite(
                to_arrow(collapsed, table.schema(), batch_id),
                overwrite_filter=In("order_id", keys),
                snapshot_properties={"cdc.batch-id": str(batch_id)},
                branch=branch,
            )
    total_before = int(table.snapshot_by_id(base).summary["total-records"])
    return Staged(
        batch_id=batch_id,
        branch=branch,
        base_snapshot_id=base,
        head_snapshot_id=table.refs()[branch].snapshot_id,
        keys=keys,
        inserted=inserted,
        updated=len(collapsed.upserts.keys() & existing),
        deleted=deleted,
        expected_rows=total_before + inserted - deleted,
        before=before,
    )


# Rows the batch didn't touch are the same files main already had, and main passed these checks
# when it was published, so only the touched orders need looking at.
CHECKS = (
    (
        "orders appear more than once",
        "select count(*) from (select order_id from staged group by 1 having count(*) > 1)",
    ),
    ("rows have no customer_id", "select count(*) from staged where customer_id is null"),
    ("rows have no order_ts", "select count(*) from staged where order_ts is null"),
    (
        "rows have an unknown status",
        f"select count(*) from staged where status is null or status not in {STATUSES}",
    ),
    (
        "rows have a missing or negative order_total",
        "select count(*) from staged where order_total is null or order_total < 0",
    ),
    (
        "rows have item_count below 1",
        "select count(*) from staged where item_count is null or item_count < 1",
    ),
    (
        "rows were updated before the order was placed",
        "select count(*) from staged where updated_at < order_ts",
    ),
)


def audit(table: Table, staged: Staged) -> list[str]:
    """Checks against the audit branch. Returns a list of problems; empty means publish."""
    problems = []
    head = table.snapshot_by_id(staged.head_snapshot_id)
    total = int(head.summary["total-records"])
    if total != staged.expected_rows:
        problems.append(
            f"branch has {total} rows, expected {staged.expected_rows} "
            f"(+{staged.inserted} new, -{staged.deleted} deleted)"
        )
    if not staged.keys:
        return problems

    after = table.scan(
        snapshot_id=staged.head_snapshot_id, row_filter=In("order_id", staged.keys)
    ).to_arrow()
    con = duckdb.connect()
    con.register("staged", after)
    con.register("main_rows", staged.before)
    for label, sql in CHECKS:
        count = con.execute(sql).fetchone()[0]
        if count:
            problems.append(f"{count} {label}")

    moves = con.execute(
        "select m.status, s.status, count(*) from main_rows m join staged s using (order_id) "
        "where m.status <> s.status group by all"
    ).fetchall()
    backwards = [(old, new, n) for old, new, n in moves if new not in REACHABLE.get(old, set())]
    for old, new, n in backwards:
        problems.append(f"{n} orders went from {old} to {new}")
    return problems
