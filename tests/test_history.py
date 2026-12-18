from datetime import UTC, datetime, timedelta

import pytest

from cdc_lakehouse import history
from cdc_lakehouse.pipeline import AuditFailed, run
from cdc_lakehouse.source import OrdersSource, without_column, write_batch
from cdc_lakehouse.tables import SILVER
from tests.helpers import normalize_truth, silver_state


@pytest.fixture
def lake(catalog, tmp_path):
    """Six batches through the pipeline, plus the true table after each one."""
    src = OrdersSource(coupon_from_batch=4)
    truth = {}
    for batch_id in range(1, 7):
        write_batch(src.next_batch(), tmp_path / "landing")
        truth[batch_id] = normalize_truth(src.state())
    run(catalog, tmp_path / "landing")
    return catalog, truth, src, tmp_path / "landing"


def test_time_travel_to_any_batch_gives_the_table_as_it_was(lake):
    catalog, truth, *_ = lake
    table = catalog.load_table(SILVER)
    for batch_id in (1, 3, 6):
        snap = history.as_of_batch(table, batch_id)
        assert silver_state(table, snap.snapshot_id) == truth[batch_id]


def test_old_snapshots_are_read_with_the_schema_they_were_written_with(lake):
    catalog, *_ = lake
    table = catalog.load_table(SILVER)
    before = table.scan(snapshot_id=history.as_of_batch(table, 3).snapshot_id).to_arrow()
    after = table.scan(snapshot_id=history.as_of_batch(table, 4).snapshot_id).to_arrow()
    assert "coupon_code" not in before.column_names
    assert "coupon_code" in after.column_names


def test_main_never_pointed_at_a_half_applied_batch(lake):
    # A copy-on-write batch is two snapshots: the overwrite that drops the rewritten files,
    # then the append. Main fast-forwards straight to the append, so the in-between state is
    # in main's lineage but never in its snapshot log, which is what time travel by timestamp
    # reads.
    catalog, *_ = lake
    table = catalog.load_table(SILVER)
    pointed_at = {entry.snapshot_id for entry in table.history()}
    heads = {history.as_of_batch(table, b).snapshot_id for b in range(1, 7)}
    initial = history.main_history(table)[0].snapshot_id
    assert pointed_at == heads | {initial}

    for snap in history.main_history(table):
        if snap.snapshot_id not in pointed_at:
            assert table.snapshot_as_of_timestamp(snap.timestamp_ms).snapshot_id != snap.snapshot_id


def test_a_batch_that_failed_audit_never_shows_up_on_main(lake):
    catalog, truth, src, landing = lake
    write_batch(without_column(src.next_batch(), "customer_id"), landing)
    with pytest.raises(AuditFailed):
        run(catalog, landing)

    table = catalog.load_table(SILVER)
    on_main = {s.snapshot_id for s in history.main_history(table)}
    assert table.refs()["audit-00007"].snapshot_id not in on_main
    assert [history.batch_of(s) for s in history.main_history(table)][-1] == 6
    with pytest.raises(LookupError, match="batch 7 hasn't been published"):
        history.as_of_batch(table, 7)
    assert silver_state(table) == truth[6]


def test_diff_matches_what_changed_in_the_source(lake):
    catalog, truth, *_ = lake
    table = catalog.load_table(SILVER)
    a, b = history.as_of_batch(table, 2), history.as_of_batch(table, 3)
    result = history.diff(table, a.snapshot_id, b.snapshot_id)

    assert result.added == sorted(truth[3].keys() - truth[2].keys())
    assert result.removed == sorted(truth[2].keys() - truth[3].keys())
    expected_changed = {k for k in truth[2].keys() & truth[3].keys() if truth[2][k] != truth[3][k]}
    assert set(result.changed) == expected_changed
    assert all("_lsn" not in c for c in result.changed.values())


def test_a_tag_keeps_its_snapshot_through_expiry(lake):
    catalog, truth, *_ = lake
    table = catalog.load_table(SILVER)
    tagged = history.as_of_batch(table, 2)
    history.tag(table, "close-test", tagged.snapshot_id)

    table.maintenance.expire_snapshots().older_than(
        datetime.now(UTC) + timedelta(minutes=1)
    ).commit()
    table = catalog.load_table(SILVER)
    remaining = {s.snapshot_id for s in table.snapshots()}
    assert remaining == {tagged.snapshot_id, table.current_snapshot().snapshot_id}
    snap = table.snapshot_by_name("close-test")
    assert silver_state(table, snap.snapshot_id) == truth[2]
    assert silver_state(table) == truth[6]


def test_log_and_diff_commands(lake, capsys):
    catalog, *_ = lake
    root = catalog.properties["uri"].removeprefix("sqlite:///").rsplit("/", 1)[0]
    assert history.main(["--lake", root, "log"]) == 0
    log = capsys.readouterr().out.splitlines()
    assert log[0].split()[0] == "snapshot"
    # id, date, time, operation, batch, ...
    assert any(line.split()[4:5] == ["6"] for line in log[1:])

    assert history.main(["--lake", root, "diff", "5", "6"]) == 0
    assert capsys.readouterr().out.startswith("batch 5 -> 6: ")
