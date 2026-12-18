"""A simulated OLTP orders table that emits Debezium-style change events.

The feed it produces has the problems a real one has:

* at-least-once delivery, so a few events arrive twice,
* events inside a batch are not strictly in LSN order,
* the tail of the previous batch gets delivered again (connector restart),
* hard deletes, when ops purges test orders,
* a column, coupon_code, that the application team adds partway through.

It also keeps the table's true contents, which is what the tests compare silver against.
"""

from __future__ import annotations

import copy
import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

# next status -> relative weight
NEXT_STATUS = {
    "PLACED": {"PAID": 12, "CANCELLED": 1},
    "PAID": {"SHIPPED": 20, "CANCELLED": 1},
    "SHIPPED": {"DELIVERED": 1},
}
STATES = ("CA", "TX", "NY", "FL", "IL", "WA", "GA", "NC", "OH", "AZ", "CO", "NJ")
COUPONS = ("WELCOME10", "CYBER25", "FREESHIP")


def iso(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


@dataclass
class Batch:
    batch_id: int
    events: list[dict]


class OrdersSource:
    def __init__(
        self,
        seed: int = 11,
        start: datetime = datetime(2026, 11, 30, 5, 58, 48, tzinfo=UTC),
        batch_hours: float = 3.0,
        changes_per_batch: int = 150,
        coupon_from_batch: int = 5,
    ):
        self._rng = random.Random(seed)
        self.clock = start
        self.batch_hours = batch_hours
        self.changes_per_batch = changes_per_batch
        self.coupon_from_batch = coupon_from_batch
        self.lsn = 7_340_000
        self.batch_id = 0
        self.rows: dict[int, dict] = {}
        self._next_order_id = 100_001
        self._last_batch: list[dict] = []

    def state(self) -> dict[int, dict]:
        """The table as it really is right now."""
        return copy.deepcopy(self.rows)

    def next_batch(self) -> Batch:
        self.batch_id += 1
        step = timedelta(hours=self.batch_hours) / self.changes_per_batch
        events = []
        for _ in range(self.changes_per_batch):
            self.clock += step
            events.append(self._change())
        delivered = self._deliver(events)
        self._last_batch = events
        return Batch(self.batch_id, delivered)

    def _change(self) -> dict:
        open_ids = [oid for oid, row in self.rows.items() if row["status"] in NEXT_STATUS]
        roll = self._rng.random()
        if roll < 0.4 or not open_ids:
            return self._insert()
        if roll < 0.46:
            placed = [oid for oid in open_ids if self.rows[oid]["status"] == "PLACED"]
            if placed:
                return self._edit_cart(self._rng.choice(placed))
        if roll < 0.985:
            return self._advance(self._rng.choice(open_ids))
        return self._delete(self._rng.choice(list(self.rows)))

    def _insert(self) -> dict:
        order_id = self._next_order_id
        self._next_order_id += self._rng.randint(1, 3)
        items = self._rng.randint(1, 6)
        row = {
            "order_id": order_id,
            "customer_id": self._rng.randint(2_000, 2_600),
            "status": "PLACED",
            "order_ts": iso(self.clock),
            "updated_at": iso(self.clock),
            "order_total": self._total(items),
            "item_count": items,
            "ship_state": self._rng.choice(STATES),
        }
        if self.batch_id >= self.coupon_from_batch:
            row["coupon_code"] = self._rng.choice(COUPONS) if self._rng.random() < 0.3 else None
        self.rows[order_id] = row
        return self._event("c", None, row)

    def _edit_cart(self, order_id: int) -> dict:
        before = self.rows[order_id]
        old_items = before["item_count"]
        items = max(1, old_items + self._rng.choice((-1, 1, 2)))
        if items == old_items:
            items += 1
        # keep the average item price, so the total moves by roughly what was added or removed
        old_cents = int(before["order_total"].replace(".", ""))
        cents = round(old_cents * items / old_items)
        total = f"{cents // 100}.{cents % 100:02d}"
        after = self._touch(before, item_count=items, order_total=total)
        return self._event("u", before, after)

    def _advance(self, order_id: int) -> dict:
        before = self.rows[order_id]
        options = NEXT_STATUS[before["status"]]
        status = self._rng.choices(list(options), weights=list(options.values()))[0]
        after = self._touch(before, status=status)
        return self._event("u", before, after)

    def _delete(self, order_id: int) -> dict:
        before = self.rows.pop(order_id)
        return self._event("d", before, None)

    def _touch(self, before: dict, **changes) -> dict:
        after = {**before, **changes, "updated_at": iso(self.clock)}
        if self.batch_id >= self.coupon_from_batch:
            after.setdefault("coupon_code", None)
        self.rows[before["order_id"]] = after
        return after

    def _total(self, items: int) -> str:
        # Debezium with decimal.handling.mode=string sends "60.40", not 60.4
        cents = sum(self._rng.randint(799, 12_999) for _ in range(items))
        return f"{cents // 100}.{cents % 100:02d}"

    def _event(self, op: str, before: dict | None, after: dict | None) -> dict:
        # LSNs only ever go up, but not one at a time: other tables share the WAL.
        self.lsn += self._rng.randint(1, 40)
        ts_ms = int(self.clock.timestamp() * 1000)
        return {
            "op": op,
            "ts_ms": ts_ms + self._rng.randint(20, 900),
            "source": {
                "connector": "postgresql",
                "db": "shop",
                "table": "orders",
                "lsn": self.lsn,
                "ts_ms": ts_ms,
            },
            "before": copy.deepcopy(before),
            "after": copy.deepcopy(after),
        }

    def _deliver(self, events: list[dict]) -> list[dict]:
        out = list(events)
        for event in self._rng.sample(events, k=max(1, len(events) // 40)):
            out.insert(self._rng.randrange(len(out) + 1), copy.deepcopy(event))
        for _ in range(len(out) // 25):
            i = self._rng.randrange(len(out) - 1)
            out[i], out[i + 1] = out[i + 1], out[i]
        if self._last_batch:
            out[:0] = copy.deepcopy(self._last_batch[-3:])
        return out


def without_column(batch: Batch, column: str) -> Batch:
    """The same batch as a connector with `column` in its column.exclude.list would send it."""
    events = copy.deepcopy(batch.events)
    for event in events:
        for image in (event["before"], event["after"]):
            if image:
                image.pop(column, None)
    return Batch(batch.batch_id, events)


def batch_path(landing: Path, batch_id: int) -> Path:
    return landing / f"orders-{batch_id:05d}.jsonl"


def write_batch(batch: Batch, landing: Path) -> Path:
    landing.mkdir(parents=True, exist_ok=True)
    path = batch_path(landing, batch.batch_id)
    path.write_text("".join(json.dumps(e) + "\n" for e in batch.events), encoding="utf-8")
    return path
