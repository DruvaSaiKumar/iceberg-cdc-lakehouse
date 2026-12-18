import pytest

from cdc_lakehouse import bronze
from cdc_lakehouse.source import OrdersSource, without_column, write_batch
from cdc_lakehouse.tables import BRONZE


@pytest.fixture
def table(catalog):
    return catalog.load_table(BRONZE)


def test_land_keeps_every_delivered_event(table):
    batch = OrdersSource().next_batch()
    assert bronze.land(table, 1, batch.events) == len(batch.events)
    assert table.scan().count() == len(batch.events)
    assert bronze.last_landed(table) == 1


def test_landing_the_same_batch_twice_is_a_no_op(table):
    batch = OrdersSource().next_batch()
    bronze.land(table, 1, batch.events)
    snapshots = len(table.snapshots())
    assert bronze.land(table, 1, batch.events) == 0
    assert len(table.snapshots()) == snapshots


def test_batches_must_land_in_order(table):
    src = OrdersSource()
    src.next_batch()
    with pytest.raises(ValueError, match="bronze is at batch 0"):
        bronze.land(table, 2, src.next_batch().events)


def test_data_and_progress_marker_are_one_commit(table):
    bronze.land(table, 1, OrdersSource().next_batch().events)
    # one new metadata file for the append plus property change, not two
    assert len(table.metadata.metadata_log) == 1
    assert table.current_snapshot().summary["cdc.batch-id"] == "1"


def test_read_batch_returns_only_that_batch(table):
    src = OrdersSource()
    first, second = src.next_batch(), src.next_batch()
    bronze.land(table, 1, first.events)
    bronze.land(table, 2, second.events)

    plan = list(table.scan(row_filter="batch_id = 2").plan_files())
    assert len(plan) == 1  # pruned by file stats, not partitioning

    rows = bronze.read_batch(table, 2)
    assert sorted(r["lsn"] for r in rows) == sorted(e["source"]["lsn"] for e in second.events)
    deletes = [r for r in rows if r["op"] == "d"]
    assert all(r["after"] is None and r["before"]["order_id"] == r["order_id"] for r in deletes)


def test_replace_swaps_a_bad_batch(table):
    src = OrdersSource()
    good = src.next_batch()
    bad = without_column(good, "customer_id")
    bronze.land(table, 1, bad.events)

    bronze.replace(table, 1, good.events, applied_through=0)
    rows = bronze.read_batch(table, 1)
    assert len(rows) == len(good.events)
    assert all("customer_id" in r["after"] for r in rows if r["after"])
    assert table.current_snapshot().summary["cdc.replaced"] == "true"


def test_replace_refuses_once_silver_has_the_batch(table):
    batch = OrdersSource().next_batch()
    bronze.land(table, 1, batch.events)
    with pytest.raises(ValueError, match="already applied"):
        bronze.replace(table, 1, batch.events, applied_through=1)
    with pytest.raises(ValueError, match="never landed"):
        bronze.replace(table, 2, batch.events, applied_through=1)


def test_read_landing_file(tmp_path):
    batch = OrdersSource().next_batch()
    path = write_batch(batch, tmp_path)
    assert bronze.read_landing_file(path) == batch.events
