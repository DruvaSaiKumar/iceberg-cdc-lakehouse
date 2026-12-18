import pytest

from cdc_lakehouse import bronze, gold, silver
from cdc_lakehouse.pipeline import AuditFailed, apply_to_silver, main, run
from cdc_lakehouse.reconcile import differences, silver_rows, source_rows
from cdc_lakehouse.source import OrdersSource, batch_path, without_column, write_batch
from cdc_lakehouse.tables import BRONZE, GOLD, SILVER


@pytest.fixture
def landing(tmp_path):
    return tmp_path / "landing"


def write(src, landing, n):
    for _ in range(n):
        write_batch(src.next_batch(), landing)


def test_silver_matches_the_source_after_every_batch(catalog, landing):
    src = OrdersSource()
    for batch_id in range(1, 9):
        write_batch(src.next_batch(), landing)
        [report] = run(catalog, landing)
        assert report.batch_id == batch_id
        table = catalog.load_table(SILVER)
        assert silver_rows(table) == source_rows(src.state())
        assert report.rows == len(src.state())


def test_rerunning_changes_nothing(catalog, landing):
    write(OrdersSource(), landing, 3)
    run(catalog, landing)
    before = {name: catalog.load_table(name).metadata_location for name in (BRONZE, SILVER, GOLD)}
    assert run(catalog, landing) == []
    after = {name: catalog.load_table(name).metadata_location for name in (BRONZE, SILVER, GOLD)}
    assert before == after


def test_picks_up_after_dying_between_bronze_and_silver(catalog, landing):
    src = OrdersSource()
    write(src, landing, 1)
    run(catalog, landing)
    write(src, landing, 1)
    bronze_table = catalog.load_table(BRONZE)
    bronze.land(bronze_table, 2, bronze.read_landing_file(batch_path(landing, 2)))

    [report] = run(catalog, landing)
    assert report.landed == 0
    assert catalog.load_table(BRONZE).scan().count() == bronze_table.scan().count()
    assert silver_rows(catalog.load_table(SILVER)) == source_rows(src.state())


def test_picks_up_after_dying_between_silver_and_gold(catalog, landing):
    src = OrdersSource()
    write(src, landing, 1)
    run(catalog, landing)
    write(src, landing, 1)
    bronze.land(catalog.load_table(BRONZE), 2, bronze.read_landing_file(batch_path(landing, 2)))
    apply_to_silver(catalog, 2)
    assert gold.last_refreshed(catalog.load_table(GOLD)) == 1

    assert run(catalog, landing) == []
    assert gold.last_refreshed(catalog.load_table(GOLD)) == 2


def test_bad_batch_stops_the_run_and_a_reload_fixes_it(catalog, landing):
    src = OrdersSource()
    write(src, landing, 3)
    good_4 = src.next_batch()
    write_batch(without_column(good_4, "customer_id"), landing)
    write(src, landing, 1)

    with pytest.raises(AuditFailed) as failure:
        run(catalog, landing)
    assert failure.value.batch_id == 4
    assert failure.value.problems[0].endswith("rows have no customer_id")
    assert silver.last_applied(catalog.load_table(SILVER)) == 3
    assert bronze.last_landed(catalog.load_table(BRONZE)) == 4
    assert "audit-00004" in catalog.load_table(SILVER).refs()

    # the connector config is fixed and batch 4 is extracted again
    write_batch(good_4, landing)
    reports = run(catalog, landing, reload=[4])
    assert [r.batch_id for r in reports] == [4, 5]
    table = catalog.load_table(SILVER)
    assert silver_rows(table) == source_rows(src.state())
    assert set(table.refs()) == {"main"}


def test_reload_is_refused_once_silver_has_the_batch(catalog, landing):
    write(OrdersSource(), landing, 2)
    run(catalog, landing)
    with pytest.raises(ValueError, match="already applied"):
        run(catalog, landing, reload=[2])


def test_coupon_code_column_is_added_when_it_first_has_a_value(catalog, landing):
    src = OrdersSource(coupon_from_batch=3)
    write(src, landing, 4)
    reports = run(catalog, landing)
    assert [r.new_columns for r in reports] == [[], [], ["coupon_code"], []]

    table = catalog.load_table(SILVER)
    assert table.schema().find_field("coupon_code").doc == "first seen in batch 3"
    assert silver_rows(table) == source_rows(src.state())


def test_cli(catalog, landing, tmp_path, capsys):
    write(OrdersSource(), landing, 2)
    lake = tmp_path / "lake"
    assert main(["--landing", str(landing), "--lake", str(lake)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in out] == ["batch 1", "batch 2"]
    assert main(["--landing", str(landing), "--lake", str(lake)]) == 0
    assert capsys.readouterr().out.strip() == "nothing new to process"


def test_differences_reports_what_is_off(catalog, landing):
    src = OrdersSource()
    write(src, landing, 2)
    run(catalog, landing)
    table = catalog.load_table(SILVER)
    assert differences(table, src.state()) == []

    state = src.state()
    some_id = next(iter(state))
    state[some_id]["status"] = "DELIVERED" if state[some_id]["status"] != "DELIVERED" else "PAID"
    state[1] = {**state[some_id], "order_id": 1}
    problems = differences(table, state)
    assert problems == ["1 missing from silver", problems[1]]
    assert problems[1].startswith(f"{some_id} differs")
