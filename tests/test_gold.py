from datetime import UTC, date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from cdc_lakehouse import gold
from cdc_lakehouse.pipeline import run
from cdc_lakehouse.source import OrdersSource, write_batch
from cdc_lakehouse.tables import GOLD, SILVER


def gold_rows(catalog):
    rows = catalog.load_table(GOLD).scan().to_arrow().sort_by("order_date").to_pylist()
    return [(r["order_date"], r["orders"], r["cancelled"], r["revenue"]) for r in rows]


def test_incremental_refresh_matches_a_full_rebuild(catalog, tmp_path):
    src = OrdersSource()
    for _ in range(8):
        write_batch(src.next_batch(), tmp_path)
    run(catalog, tmp_path)

    full = gold.daily_sales(catalog.load_table(SILVER).scan().to_arrow())
    assert gold_rows(catalog) == full
    assert {d.month for d, *_ in full} == {11, 12}
    assert gold.last_refreshed(catalog.load_table(GOLD)) == 8


def _order(order_id, day, status="PLACED", total="10.00"):
    ts = datetime(2026, 10, day, 12, tzinfo=UTC)
    return {
        "order_id": order_id,
        "customer_id": 1,
        "status": status,
        "order_ts": ts,
        "updated_at": ts,
        "order_total": Decimal(total),
        "item_count": 1,
        "ship_state": "TX",
        "_lsn": order_id,
        "_batch_id": 1,
    }


def test_a_month_whose_orders_were_all_deleted_loses_its_rows(catalog):
    silver = catalog.load_table(SILVER)
    silver.append(pa.Table.from_pylist([_order(1, 3), _order(2, 3)], silver.schema().as_arrow()))
    assert gold.refresh(catalog, {date(2026, 10, 1)}, through_batch=1) == 1

    silver.delete("order_id in (1, 2)")
    assert gold.refresh(catalog, {date(2026, 10, 1)}, through_batch=2) == 0
    assert gold_rows(catalog) == []


def test_revenue_leaves_out_cancelled_orders(catalog):
    silver = catalog.load_table(SILVER)
    orders = [
        _order(1, 5, total="25.50"),
        _order(2, 5, "CANCELLED", "99.99"),
        _order(3, 6, "CANCELLED", "5.00"),
    ]
    silver.append(pa.Table.from_pylist(orders, silver.schema().as_arrow()))
    gold.refresh(catalog, {date(2026, 10, 1)}, through_batch=1)
    assert gold_rows(catalog) == [
        (date(2026, 10, 5), 2, 1, Decimal("25.50")),
        (date(2026, 10, 6), 1, 1, Decimal("0.00")),
    ]


def test_months_touched_reads_before_images_too():
    changes = [
        {"before": {"order_ts": "2026-11-30T23:59:00Z"}, "after": None},
        {"before": None, "after": {"order_ts": "2026-12-01T00:01:00Z"}},
    ]
    assert gold.months_touched(changes) == {date(2026, 11, 1), date(2026, 12, 1)}


@pytest.mark.parametrize(
    "month, following",
    [(date(2026, 11, 1), date(2026, 12, 1)), (date(2026, 12, 1), date(2027, 1, 1))],
)
def test_next_month(month, following):
    assert gold._next_month(month) == following
