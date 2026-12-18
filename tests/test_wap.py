import pyarrow.compute as pc
import pytest

from cdc_lakehouse import silver, wap
from cdc_lakehouse.source import Batch, OrdersSource, without_column
from cdc_lakehouse.tables import SILVER


def as_changes(events):
    return [
        {
            "lsn": e["source"]["lsn"],
            "op": e["op"],
            "order_id": (e["after"] or e["before"])["order_id"],
            "before": e["before"],
            "after": e["after"],
        }
        for e in events
    ]


def stage_batch(table, batch):
    collapsed = silver.collapse(as_changes(batch.events), silver.high_water(table))
    silver.evolve_schema(table, collapsed, batch.batch_id)
    return collapsed, silver.stage(table, collapsed, batch.batch_id)


def publish(table, staged, collapsed):
    wap.publish(
        table,
        staged.branch,
        staged.base_snapshot_id,
        staged.head_snapshot_id,
        {silver.LAST_APPLIED: str(staged.batch_id), silver.HIGH_WATER_LSN: str(collapsed.max_lsn)},
    )


@pytest.fixture
def table(catalog):
    return catalog.load_table(SILVER)


def test_staged_rows_are_invisible_on_main_until_published(table):
    collapsed, staged = stage_batch(table, OrdersSource().next_batch())
    assert table.scan().count() == 0
    assert table.scan(snapshot_id=staged.head_snapshot_id).count() == staged.expected_rows > 0
    assert silver.audit(table, staged) == []

    publish(table, staged, collapsed)
    assert table.scan().count() == staged.expected_rows
    assert table.current_snapshot().snapshot_id == staged.head_snapshot_id
    assert set(table.refs()) == {"main"}
    assert silver.last_applied(table) == 1
    assert silver.high_water(table) == collapsed.max_lsn


def test_counts_line_up_with_the_source(table):
    src = OrdersSource()
    for _ in range(3):
        collapsed, staged = stage_batch(table, src.next_batch())
        assert silver.audit(table, staged) == []
        publish(table, staged, collapsed)
    assert table.scan().count() == len(src.state())


def test_failed_audit_leaves_main_alone_and_keeps_the_branch(table):
    src = OrdersSource()
    collapsed, staged = stage_batch(table, src.next_batch())
    publish(table, staged, collapsed)
    main_before = table.current_snapshot().snapshot_id

    bad = without_column(src.next_batch(), "customer_id")
    _, staged = stage_batch(table, bad)
    problems = silver.audit(table, staged)
    assert len(problems) == 1 and problems[0].endswith("rows have no customer_id")

    table.refresh()
    assert table.current_snapshot().snapshot_id == main_before
    assert "audit-00002" in table.refs()
    assert silver.last_applied(table) == 1


def test_retrying_a_batch_replaces_the_leftover_branch(table):
    src = OrdersSource()
    good = src.next_batch()
    stage_batch(table, without_column(good, "customer_id"))
    first_attempt = table.refs()["audit-00001"].snapshot_id

    collapsed, staged = stage_batch(table, good)
    assert staged.head_snapshot_id != first_attempt
    assert silver.audit(table, staged) == []
    publish(table, staged, collapsed)
    assert table.scan().count() == staged.expected_rows


def test_publish_refuses_if_main_moved(table):
    collapsed, staged = stage_batch(table, OrdersSource().next_batch())
    # someone else commits to main in between
    table.append(table.schema().as_arrow().empty_table())
    with pytest.raises(wap.PublishConflict, match="main moved"):
        publish(table, staged, collapsed)


def test_publish_refuses_if_the_branch_changed_after_audit(table):
    collapsed, staged = stage_batch(table, OrdersSource().next_batch())
    assert silver.audit(table, staged) == []
    table.append(table.schema().as_arrow().empty_table(), branch=staged.branch)
    with pytest.raises(wap.PublishConflict, match="after it was audited"):
        publish(table, staged, collapsed)


def test_audit_catches_a_merge_that_duplicated_rows(table):
    collapsed, staged = stage_batch(table, OrdersSource().next_batch())
    # simulate a buggy merge: append one already-present row again on the branch
    existing = table.scan(snapshot_id=staged.head_snapshot_id, limit=1).to_arrow()
    table.append(existing, branch=staged.branch)
    staged.head_snapshot_id = table.refs()[staged.branch].snapshot_id

    problems = silver.audit(table, staged)
    assert any("expected" in p for p in problems)
    assert "1 orders appear more than once" in problems


def test_audit_catches_status_going_backwards(table):
    src = OrdersSource()
    collapsed, staged = stage_batch(table, src.next_batch())
    publish(table, staged, collapsed)

    row = table.scan(row_filter="status = 'PLACED'", limit=1).to_arrow().to_pylist()[0]
    image = {
        **{k: v for k, v in row.items() if not k.startswith("_")},
        "order_ts": row["order_ts"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
        "order_total": str(row["order_total"]),
    }
    shipped = {**image, "status": "SHIPPED"}
    regressed = {**image, "status": "PAID"}
    lsn = silver.high_water(table)
    for batch_id, after in ((2, shipped), (3, regressed)):
        change = {
            "lsn": lsn + batch_id,
            "op": "u",
            "order_id": row["order_id"],
            "before": image,
            "after": after,
        }
        collapsed = silver.collapse([change], silver.high_water(table))
        staged = silver.stage(table, collapsed, batch_id)
        problems = silver.audit(table, staged)
        if batch_id == 2:
            assert problems == []
            publish(table, staged, collapsed)
    assert problems == ["1 orders went from SHIPPED to PAID"]


def test_a_batch_of_only_replays_publishes_nothing_but_still_advances(table):
    src = OrdersSource()
    first = src.next_batch()
    collapsed, staged = stage_batch(table, first)
    publish(table, staged, collapsed)
    head = table.current_snapshot().snapshot_id

    replay_only = Batch(2, first.events[-3:])
    collapsed, staged = stage_batch(table, replay_only)
    assert collapsed.replayed == 3 and staged.keys == []
    assert silver.audit(table, staged) == []
    publish(table, staged, collapsed)
    assert table.current_snapshot().snapshot_id == head
    assert silver.last_applied(table) == 2


def test_new_column_lands_before_the_lineage_columns(table):
    src = OrdersSource(coupon_from_batch=1)
    collapsed, staged = stage_batch(table, src.next_batch())
    assert silver.audit(table, staged) == []
    publish(table, staged, collapsed)
    names = [f.name for f in table.schema().fields]
    assert names[-3:] == ["coupon_code", "_lsn", "_batch_id"]
    coupons = pc.count(table.scan().to_arrow()["coupon_code"]).as_py()
    assert coupons > 0
