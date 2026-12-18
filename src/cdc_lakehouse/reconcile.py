"""Comparing silver with the simulated source table, row by row."""

from __future__ import annotations

from pyiceberg.table import Table

from cdc_lakehouse.source import iso


def source_rows(state: dict[int, dict]) -> dict[int, dict]:
    # orders written before coupon_code existed don't have the key at all
    return {oid: {**row, "coupon_code": row.get("coupon_code")} for oid, row in state.items()}


def silver_rows(table: Table, snapshot_id: int | None = None) -> dict[int, dict]:
    """Silver rows in the same shape as the source's row images."""
    out = {}
    for row in table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist():
        out[row["order_id"]] = {
            "order_id": row["order_id"],
            "customer_id": row["customer_id"],
            "status": row["status"],
            "order_ts": iso(row["order_ts"]),
            "updated_at": iso(row["updated_at"]),
            "order_total": str(row["order_total"]),
            "item_count": row["item_count"],
            "ship_state": row["ship_state"],
            "coupon_code": row.get("coupon_code"),
        }
    return out


def differences(table: Table, state: dict[int, dict]) -> list[str]:
    expected, actual = source_rows(state), silver_rows(table)
    out = [f"{k} missing from silver" for k in sorted(expected.keys() - actual.keys())]
    out += [f"{k} in silver but not in the source" for k in sorted(actual.keys() - expected.keys())]
    out += [
        f"{k} differs: silver {actual[k]} vs source {expected[k]}"
        for k in sorted(expected.keys() & actual.keys())
        if expected[k] != actual[k]
    ]
    return out
