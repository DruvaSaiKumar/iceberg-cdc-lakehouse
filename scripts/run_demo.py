"""A day and a bit of order changes, including the things that go wrong.

    python -m scripts.run_demo [--data data]

Batches 1-3 are normal. Batch 4 arrives from a connector whose column.exclude.list picked up
customer_id by mistake, fails audit, and is reloaded once the connector is fixed. In batch 5 the
app team adds coupon_code. After that bronze moves to daily partitions, November gets closed
and tagged, and batches 7-8 bring December orders and late changes to November ones.
"""

from __future__ import annotations

import argparse
import shutil
from datetime import date
from pathlib import Path

from cdc_lakehouse import history, pipeline
from cdc_lakehouse.bronze import last_landed
from cdc_lakehouse.catalog import open_catalog
from cdc_lakehouse.reconcile import differences
from cdc_lakehouse.silver import last_applied
from cdc_lakehouse.source import OrdersSource, without_column, write_batch
from cdc_lakehouse.tables import BRONZE, GOLD, SILVER, partition_bronze_by_day


def heading(text: str) -> None:
    print(f"\n== {text}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, default=Path("data"))
    data = parser.parse_args(argv).data
    if data.exists():
        shutil.rmtree(data)
    landing, lake = data / "landing", data / "lake"
    catalog = open_catalog(lake)
    src = OrdersSource()

    def deliver(n: int = 1) -> None:
        for _ in range(n):
            write_batch(src.next_batch(), landing)

    heading("batches 1-3")
    deliver(3)
    pipeline.run(catalog, landing, on_batch=print)

    heading("batch 4, from a connector with customer_id in column.exclude.list")
    batch_4 = src.next_batch()
    write_batch(without_column(batch_4, "customer_id"), landing)
    try:
        pipeline.run(catalog, landing, on_batch=print)
    except pipeline.AuditFailed as exc:
        print(exc)
    silver = catalog.load_table(SILVER)
    print(
        f"bronze has batch {last_landed(catalog.load_table(BRONZE))}, silver main is still at "
        f"batch {last_applied(silver)} with {silver.scan().count()} rows; "
        f"branches: {sorted(n for n in silver.refs() if n != 'main')}"
    )

    heading("connector fixed, batch 4 extracted again and reloaded")
    write_batch(batch_4, landing)
    pipeline.run(catalog, landing, reload=[4], on_batch=print)

    heading("batch 5: the app now sends coupon_code")
    deliver()
    pipeline.run(catalog, landing, on_batch=print)

    heading("bronze switches from monthly to daily partitions, then batch 6")
    partition_bronze_by_day(catalog)
    deliver()
    pipeline.run(catalog, landing, on_batch=print)

    heading("November closed: tag silver and gold")
    history.main(["--lake", str(lake), "tag", "close-2026-11"])

    heading("batches 7-8: December, plus late changes to November orders")
    deliver(2)
    pipeline.run(catalog, landing, on_batch=print)

    heading("November 30 as reported at close vs. now")
    gold = catalog.load_table(GOLD)
    close_id = gold.snapshot_by_name("close-2026-11").snapshot_id
    for label, snapshot_id in (("at close", close_id), ("now", None)):
        rows = gold.scan(snapshot_id=snapshot_id).to_arrow().to_pylist()
        [nov30] = [r for r in rows if r["order_date"] == date(2026, 11, 30)]
        print(
            f"{label:>8}: {nov30['orders']} orders, {nov30['cancelled']} cancelled, "
            f"revenue {nov30['revenue']}"
        )

    heading("silver since close")
    history.main(["--lake", str(lake), "diff", "6", "8"])

    heading("silver vs. the source table")
    silver = catalog.load_table(SILVER)
    problems = differences(silver, src.state())
    print(f"{silver.scan().count()} orders in silver, {len(problems)} differences from the source")
    for p in problems[:10]:
        print("  ", p)

    heading("silver history")
    history.main(["--lake", str(lake), "log"])

    heading("tables")
    for name in (BRONZE, SILVER, GOLD):
        table = catalog.load_table(name)
        files = table.inspect.files().to_pylist()
        specs = sorted({f["spec_id"] for f in files})
        per_spec = ", ".join(f"spec {s}: {sum(f['spec_id'] == s for f in files)}" for s in specs)
        print(
            f"{name:22} {table.scan().count():>5} rows  {len(files):>3} data files ({per_spec})  "
            f"{len(table.snapshots()):>3} snapshots"
        )
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
