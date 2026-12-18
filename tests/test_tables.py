from datetime import UTC, datetime

import pyarrow as pa

from cdc_lakehouse.tables import BRONZE, GOLD, SILVER, create_tables, partition_bronze_by_day


def test_create_tables_is_idempotent(catalog):
    create_tables(catalog)
    assert {t for ns in ("bronze", "silver", "gold") for t in catalog.list_tables(ns)} == {
        ("bronze", "order_changes"),
        ("silver", "orders"),
        ("gold", "daily_sales"),
    }
    # still exactly one (empty) snapshot on silver
    assert len(catalog.load_table(SILVER).snapshots()) == 1


def test_silver_starts_with_an_empty_snapshot_so_branches_can_be_cut(catalog):
    silver = catalog.load_table(SILVER)
    assert silver.current_snapshot() is not None
    assert silver.current_snapshot().summary["total-records"] == "0"


def test_order_id_is_the_identifier_field(catalog):
    silver = catalog.load_table(SILVER)
    assert silver.schema().identifier_field_names() == {"order_id"}


def test_specs(catalog):
    assert [f.name for f in catalog.load_table(SILVER).spec().fields] == ["order_ts_month"]
    assert [f.name for f in catalog.load_table(GOLD).spec().fields] == ["order_date_month"]


def _bronze_row(lsn, changed_at):
    return {
        "lsn": lsn,
        "op": "c",
        "order_id": lsn,
        "changed_at": changed_at,
        "before": None,
        "after": "{}",
        "batch_id": 1,
        "ingested_at": changed_at,
    }


def test_partition_evolution_keeps_old_files_on_the_old_spec(catalog):
    bronze = catalog.load_table(BRONZE)
    arrow_schema = bronze.schema().as_arrow()
    nov_row = _bronze_row(1, datetime(2026, 11, 3, tzinfo=UTC))
    bronze.append(pa.Table.from_pylist([nov_row], arrow_schema))

    assert partition_bronze_by_day(catalog) is True
    assert partition_bronze_by_day(catalog) is False

    bronze = catalog.load_table(BRONZE)
    dec_row = _bronze_row(2, datetime(2026, 12, 1, tzinfo=UTC))
    bronze.append(pa.Table.from_pylist([dec_row], arrow_schema))

    files = bronze.inspect.files().to_pylist()
    assert sorted(f["spec_id"] for f in files) == [0, 1]
    assert [f.name for f in bronze.spec().fields] == ["changed_at_day"]

    # a filter on changed_at prunes files under both specs
    nov = bronze.scan(row_filter="changed_at < '2026-11-30T00:00:00+00:00'")
    dec = bronze.scan(row_filter="changed_at >= '2026-12-01T00:00:00+00:00'")
    assert len(list(nov.plan_files())) == 1
    assert len(list(dec.plan_files())) == 1
    assert nov.to_arrow()["lsn"].to_pylist() == [1]
    assert dec.to_arrow()["lsn"].to_pylist() == [2]
