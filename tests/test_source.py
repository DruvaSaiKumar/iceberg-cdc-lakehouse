import json

from cdc_lakehouse.source import (
    NEXT_STATUS,
    OrdersSource,
    batch_path,
    without_column,
    write_batch,
)


def _lsn(event):
    return event["source"]["lsn"]


def test_same_seed_same_feed():
    a, b = OrdersSource(seed=3), OrdersSource(seed=3)
    for _ in range(3):
        assert a.next_batch().events == b.next_batch().events
    assert a.state() == b.state()


def test_every_batch_has_a_duplicate_and_later_batches_replay_the_previous_tail():
    src = OrdersSource()
    first = src.next_batch()
    lsns = [_lsn(e) for e in first.events]
    assert len(lsns) > len(set(lsns))

    second = src.next_batch()
    replayed = [_lsn(e) for e in second.events[:3]]
    assert set(replayed) <= set(lsns)
    assert max(replayed) <= max(lsns) < min(_lsn(e) for e in second.events[3:])


def test_events_are_not_delivered_in_lsn_order():
    batch = OrdersSource().next_batch()
    lsns = [_lsn(e) for e in batch.events]
    assert lsns != sorted(lsns)


def test_status_only_moves_forward():
    src = OrdersSource(seed=5)
    reachable = {
        "PLACED": {"PAID", "CANCELLED"},
        "PAID": {"SHIPPED", "CANCELLED"},
        "SHIPPED": {"DELIVERED"},
    }
    assert {k: set(v) for k, v in NEXT_STATUS.items()} == reachable
    for _ in range(6):
        for e in src.next_batch().events:
            if e["op"] == "u" and e["before"]["status"] != e["after"]["status"]:
                assert e["after"]["status"] in reachable[e["before"]["status"]]


def test_deleted_orders_are_gone_from_state():
    src = OrdersSource(seed=9)
    deleted = set()
    for _ in range(6):
        for e in src.next_batch().events:
            if e["op"] == "d":
                deleted.add(e["before"]["order_id"])
    assert deleted
    assert not deleted & set(src.state())


def test_coupon_code_shows_up_from_the_configured_batch():
    src = OrdersSource(coupon_from_batch=3)
    for _ in range(2):
        assert all("coupon_code" not in (e["after"] or {}) for e in src.next_batch().events)
    third = src.next_batch()
    inserts = [e for e in third.events[3:] if e["op"] == "c"]  # skip the replayed tail
    assert inserts and all("coupon_code" in e["after"] for e in inserts)


def test_without_column_drops_it_from_both_images_and_leaves_the_original_alone():
    src = OrdersSource()
    src.next_batch()
    batch = src.next_batch()
    broken = without_column(batch, "customer_id")
    images = [i for e in broken.events for i in (e["before"], e["after"]) if i]
    assert images and all("customer_id" not in i for i in images)
    assert all("customer_id" in e["after"] for e in batch.events if e["after"])


def test_write_batch(tmp_path):
    batch = OrdersSource().next_batch()
    path = write_batch(batch, tmp_path / "landing")
    assert path == batch_path(tmp_path / "landing", 1)
    assert path.name == "orders-00001.jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == batch.events


def test_cart_edits_move_the_total_in_line_with_the_item_count():
    src = OrdersSource(seed=2)
    edits = []
    for _ in range(4):
        for e in src.next_batch().events:
            if e["op"] == "u" and e["before"]["item_count"] != e["after"]["item_count"]:
                edits.append(e)
    assert edits
    for e in edits:
        b, a = e["before"], e["after"]
        per_item_before = float(b["order_total"]) / b["item_count"]
        per_item_after = float(a["order_total"]) / a["item_count"]
        assert abs(per_item_before - per_item_after) < 0.01
