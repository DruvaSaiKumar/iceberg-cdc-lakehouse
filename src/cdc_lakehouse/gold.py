"""gold.daily_sales: orders, cancellations and booked revenue per day, computed in DuckDB.

Rebuilds whole months, the grain silver is partitioned by, so the silver scan only reads the
months that changed. It's a filtered overwrite rather than a dynamic partition overwrite: if
every order in a month gets deleted, that month's rows have to go too, and a dynamic overwrite
only replaces partitions that appear in the new data.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable
from datetime import date, datetime

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

from cdc_lakehouse.tables import GOLD, SILVER

LAST_REFRESHED = "cdc.last-refreshed-batch"

DAILY_SQL = """
select
    cast(order_ts as date) as order_date,
    count(*) as orders,
    count(*) filter (where status = 'CANCELLED') as cancelled,
    coalesce(sum(order_total) filter (where status <> 'CANCELLED'), 0) as revenue
from orders
group by 1
order by 1
"""


def last_refreshed(table) -> int:
    return int(table.properties.get(LAST_REFRESHED, 0))


def months_touched(changes: Iterable[dict]) -> set[date]:
    months = set()
    for change in changes:
        for image in (change["before"], change["after"]):
            if image and image.get("order_ts"):
                ts = datetime.fromisoformat(image["order_ts"])
                months.add(date(ts.year, ts.month, 1))
    return months


def daily_sales(orders: pa.Table) -> list[tuple]:
    con = duckdb.connect()
    con.execute("set TimeZone = 'UTC'")
    con.register("orders", orders)
    return con.execute(DAILY_SQL).fetchall()


def refresh(catalog: Catalog, months: set[date], through_batch: int) -> int:
    """Rebuild the given months from silver's current state. Returns rows written."""
    gold = catalog.load_table(GOLD)
    if not months:
        with gold.transaction() as tx:
            tx.set_properties({LAST_REFRESHED: str(through_batch)})
        return 0

    start, end = min(months), _next_month(max(months))
    silver = catalog.load_table(SILVER)
    orders = silver.scan(
        row_filter=And(
            GreaterThanOrEqual("order_ts", f"{start.isoformat()}T00:00:00+00:00"),
            LessThan("order_ts", f"{end.isoformat()}T00:00:00+00:00"),
        ),
        selected_fields=("order_ts", "status", "order_total"),
    ).to_arrow()

    rows = [
        {
            "order_date": d,
            "orders": n,
            "cancelled": c,
            "revenue": r,
            "refreshed_by_batch": through_batch,
        }
        for d, n, c, r in daily_sales(orders)
    ]
    with gold.transaction() as tx, warnings.catch_warnings():
        # a month being built for the first time has nothing to delete; PyIceberg warns about it
        warnings.filterwarnings("ignore", "Delete operation did not match any records")
        tx.overwrite(
            pa.Table.from_pylist(rows, schema=gold.schema().as_arrow()),
            overwrite_filter=And(
                GreaterThanOrEqual("order_date", start.isoformat()),
                LessThan("order_date", end.isoformat()),
            ),
            snapshot_properties={"cdc.batch-id": str(through_batch)},
        )
        tx.set_properties({LAST_REFRESHED: str(through_batch)})
    return len(rows)


def _next_month(d: date) -> date:
    return date(d.year + d.month // 12, d.month % 12 + 1, 1)
