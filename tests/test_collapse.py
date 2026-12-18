from decimal import Decimal

import pytest

from cdc_lakehouse.silver import SchemaDrift, collapse, new_columns, to_arrow
from cdc_lakehouse.tables import SILVER_SCHEMA


def change(lsn, order_id, op="u", **after):
    image = {"order_id": order_id, **after}
    return {
        "lsn": lsn,
        "op": op,
        "order_id": order_id,
        "before": None if op == "c" else image,
        "after": None if op == "d" else image,
    }


def test_highest_lsn_wins_regardless_of_arrival_order():
    result = collapse(
        [
            change(12, 1, status="SHIPPED"),
            change(10, 1, "c", status="PLACED"),
            change(11, 1, status="PAID"),
        ],
        high_water=0,
    )
    assert result.upserts == {1: (12, {"order_id": 1, "status": "SHIPPED"})}
    assert result.max_lsn == 12


def test_duplicates_and_replays_are_dropped_and_counted():
    result = collapse(
        [change(5, 1), change(9, 2), change(9, 2), change(11, 3)],
        high_water=8,
    )
    assert result.replayed == 1
    assert result.duplicates == 1
    assert sorted(result.upserts) == [2, 3]


def test_a_replayed_update_cannot_resurrect_a_deleted_order():
    # order 1 was deleted at lsn 20 in an earlier batch; its lsn-15 update is replayed now
    result = collapse([change(15, 1, status="PAID")], high_water=20)
    assert result.upserts == {} and result.deletes == {}


def test_delete_after_insert_in_one_batch_is_just_a_delete():
    result = collapse([change(1, 7, "c", status="PLACED"), change(2, 7, "d")], high_water=0)
    assert result.upserts == {}
    assert result.deletes == {7: 2}
    assert result.keys == [7]


def test_max_lsn_never_goes_below_the_high_water_mark():
    assert collapse([], high_water=40).max_lsn == 40
    assert collapse([change(3, 1)], high_water=40).max_lsn == 40


def test_new_column_types_are_inferred():
    result = collapse(
        [
            change(1, 1, coupon_code="CYBER25", gift=True),
            change(2, 2, coupon_code=None, gift=False, weight_kg=1),
        ],
        high_water=0,
    )
    columns = new_columns(result, SILVER_SCHEMA)
    assert {k: str(v) for k, v in columns.items()} == {
        "coupon_code": "string",
        "gift": "boolean",
        "weight_kg": "long",
    }


def test_a_column_that_is_only_ever_null_waits():
    result = collapse([change(1, 1, coupon_code=None)], high_water=0)
    assert new_columns(result, SILVER_SCHEMA) == {}


def test_mixed_types_in_a_new_column_stop_the_batch():
    result = collapse([change(1, 1, ref="A1"), change(2, 2, ref=7)], high_water=0)
    with pytest.raises(SchemaDrift, match="'ref'"):
        new_columns(result, SILVER_SCHEMA)


def _row(**overrides):
    row = {
        "customer_id": 2001,
        "status": "PLACED",
        "order_ts": "2026-11-30T05:47:00Z",
        "updated_at": "2026-11-30T05:47:00Z",
        "order_total": "60.40",
        "item_count": 2,
        "ship_state": "TX",
    }
    return {**row, **overrides}


def test_to_arrow_converts_types_and_adds_lineage_columns():
    result = collapse([change(31, 1, "c", **_row())], high_water=0)
    [row] = to_arrow(result, SILVER_SCHEMA, batch_id=4).to_pylist()
    assert row["order_total"] == Decimal("60.40")
    assert row["order_ts"].isoformat() == "2026-11-30T05:47:00+00:00"
    assert (row["_lsn"], row["_batch_id"]) == (31, 4)


def test_a_missing_column_becomes_null_for_the_audit_to_catch():
    image = _row()
    del image["customer_id"]
    [row] = to_arrow(collapse([change(1, 1, **image)], 0), SILVER_SCHEMA, 1).to_pylist()
    assert row["customer_id"] is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"item_count": "2"},
        {"order_total": 60.4},
        {"order_total": "60.401"},
        {"order_total": "12345678901.00"},
        {"order_ts": "2026-11-30T05:47:00"},
        {"customer_id": True},
        {"ship_state": 48},
    ],
)
def test_values_that_dont_fit_raise_schema_drift(overrides):
    result = collapse([change(1, 1, **_row(**overrides))], high_water=0)
    with pytest.raises(SchemaDrift):
        to_arrow(result, SILVER_SCHEMA, 1)
