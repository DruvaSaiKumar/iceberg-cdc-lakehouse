"""Comparing silver to the simulator's true table."""

from cdc_lakehouse.source import iso


def normalize_truth(rows: dict[int, dict]) -> dict[int, dict]:
    # rows created before coupon_code existed don't have the key at all
    return {oid: {**row, "coupon_code": row.get("coupon_code")} for oid, row in rows.items()}


def silver_state(table, snapshot_id=None) -> dict[int, dict]:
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
