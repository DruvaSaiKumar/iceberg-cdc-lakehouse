# iceberg-cdc-lakehouse

[![CI](https://github.com/DruvaSaiKumar/iceberg-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/DruvaSaiKumar/iceberg-cdc-lakehouse/actions/workflows/ci.yml)

Change data capture from an orders database into Apache Iceberg tables. The pipeline is Python
(PyIceberg, PyArrow, DuckDB); table maintenance is Spark, run against the same catalog.

This is a personal project on synthetic data. The "database" is a small simulator that emits a
Debezium-style change feed, with the problems a real one has: events delivered twice, events out
of order, the tail of a batch replayed after a connector restart, hard deletes, and a column the
app team adds halfway through. The simulator also knows the true table contents, so every test
can check silver against what the source actually holds.

## How it works

```mermaid
flowchart LR
    L[landing/orders-NNNNN.jsonl] --> B[(bronze.order_changes)]
    B --> C[collapse: one change per order]
    C --> A[audit-NNNNN branch of silver.orders]
    A -->|checks pass| M[(silver.orders main)]
    A -->|checks fail| X[stop, branch kept]
    M --> G[(gold.daily_sales)]
    S[Spark, CI only] -.->|compaction, expiry, orphan cleanup| B & M & G
```

**Bronze** (`bronze.order_changes`) stores every event exactly as delivered, duplicates and all,
with the row images as JSON text. A new upstream column never needs a bronze change.

**Silver** (`silver.orders`) is the current state of each order. A batch is collapsed to the
highest-LSN change per order, written to a branch named for the batch, and checked there:
row count against what the batch should have done, no duplicate keys, required fields present,
statuses valid, and no order moving backwards (DELIVERED to PAID, say). Only then does main
fast-forward to the audited snapshot. If a check fails, main doesn't move, the run stops, and the
branch stays around to look at.

**Gold** (`gold.daily_sales`) is orders, cancellations and booked revenue per day, computed in
DuckDB. Only the months a batch touched get rebuilt.

## Decisions worth explaining

Replays are filtered with a high-water LSN, not by comparing each event to the row's stored LSN.
The per-row approach has a hole: once an order is deleted there's no row left to compare with,
so a replayed update from before the delete would bring the order back.

Each step stores its progress (`cdc.last-landed-batch`, `cdc.last-applied-batch`,
`cdc.high-water-lsn`, `cdc.last-refreshed-batch`) as table properties in the same commit as its
data. A rerun after a crash at any point picks up where it stopped without landing or applying
anything twice. Snapshot summaries are the usual place for this (the Flink sink keeps its
checkpoint id there), but Spark's compaction adds snapshots without them, and expiry eventually
removes the ones that had them.

Publishing is a fast-forward plus the property update in one commit. Since main jumps straight to
the last snapshot of each batch, the in-between state of a copy-on-write batch (the overwrite
snapshot that has already dropped the rewritten files) is in main's lineage but never in its
snapshot log. So time travel by timestamp can't land on a half-applied batch. There's a test for
this. If anything else commits to main between staging and publish, publish refuses. The catalog
would reject that commit anyway, but this way the error says what happened.

New columns are added automatically, but only once a non-null value shows up. Before that there's
nothing to infer a type from. Anything else that doesn't fit the schema (a string in an integer
column, a float where money should be an exact decimal string, a timestamp with no offset) stops
the batch with `SchemaDrift`.

Bronze moved from monthly to daily partitions partway through the demo, because nearly every read
of bronze is "what changed for these orders yesterday". Old files keep the old spec and nothing is
rewritten. A filter on `changed_at` prunes files under both specs.

Gold uses an overwrite filtered on the affected months, not a dynamic partition overwrite. If
every order in a month gets deleted, that month's rows have to go too, and a dynamic overwrite
only replaces partitions that appear in the new data.

Silver is copy-on-write: every data file holding a touched order gets rewritten. The history log
below shows the cost. To apply 131 changes, batch 8 dropped files holding 394 rows and wrote the
317 it didn't touch back out unchanged. At real volume I'd switch to merge-on-read, which Spark
and Flink can write; PyIceberg 0.12 reads delete files but doesn't write them.

## Run it

Python 3.11+.

```bash
python -m venv .venv && source .venv/bin/activate    # .venv\Scripts\activate on Windows
pip install -e ".[dev]"
pytest
python -m scripts.run_demo
```

The demo runs eight batches, two incidents and a month-end close into `data/`. Real output,
trimmed:

```
== batches 1-3
batch 1: 153 events landed, 0 replayed and 3 duplicate skipped -> 54 new, 0 updated, 0 deleted; silver has 54 rows
batch 2: 156 events landed, 3 replayed and 3 duplicate skipped -> 69 new, 21 updated, 4 deleted; silver has 119 rows
batch 3: 156 events landed, 3 replayed and 3 duplicate skipped -> 62 new, 42 updated, 4 deleted; silver has 177 rows

== batch 4, from a connector with customer_id in column.exclude.list
batch 4 failed audit; main is unchanged and the staged data is on branch audit-00004
  - 118 rows have no customer_id
bronze has batch 4, silver main is still at batch 3 with 177 rows; branches: ['audit-00004']

== connector fixed, batch 4 extracted again and reloaded
batch 4: already in bronze, 3 replayed and 3 duplicate skipped -> 69 new, 49 updated, 3 deleted; silver has 243 rows

== batch 5: the app now sends coupon_code
batch 5: 156 events landed, 3 replayed and 3 duplicate skipped -> 62 new, 63 updated, 0 deleted; silver has 305 rows; new column coupon_code

== November closed: tag silver and gold
...
== November 30 as reported at close vs. now
at close: 364 orders, 26 cancelled, revenue 80677.63
     now: 362 orders, 34 cancelled, revenue 78442.43

== silver vs. the source table
468 orders in silver, 0 differences from the source
```

The pipeline and history tools also run on their own:

```bash
python -m cdc_lakehouse.pipeline --landing data/landing --lake data/lake
python -m cdc_lakehouse.pipeline --landing data/landing --lake data/lake --reload 4
python -m cdc_lakehouse.history --lake data/lake log
python -m cdc_lakehouse.history --lake data/lake diff 6 8
python -m cdc_lakehouse.history --lake data/lake tag close-2026-11
```

```
           snapshot  committed (UTC)      operation  batch  +rows  -rows  total
...
3457954380493653060  2026-12-18 00:28:38  overwrite      6    223    283    245
5387141155539590330  2026-12-18 00:28:38  append         6    119      0    364
4197854549516206050  2026-12-18 00:28:39  overwrite      7    256    342    278
1475106449698143423  2026-12-18 00:28:39  append         7    138      0    416
2553338262521580586  2026-12-18 00:28:39  overwrite      8    317    394    339
2079344082575203725  2026-12-18 00:28:39  append         8    129      0    468
tag close-2026-11 -> 5387141155539590330
```

## Spark maintenance

`jobs/spark_maintenance.py` runs in CI after the demo. Spark 4.1 with Iceberg 1.11 opens the same
SQLite catalog through Iceberg's `JdbcCatalog`; PyIceberg's SQL catalog uses the same tables. The
job:

1. checks Spark reads exactly the rows PyIceberg reads from all three tables, at the same main
   snapshot, and that `VERSION AS OF 'close-2026-11'` matches too;
2. plants a data file that was never committed, as if a writer died mid-write;
3. runs `rewrite_data_files`, `expire_snapshots` (keeping the current snapshot and anything
   tagged) and `remove_orphan_files`, the last one as a dry run first, which has to find only
   the planted file;
4. reads everything back with PyIceberg, which has to get the same rows, and pushes a ninth batch
   through the pipeline on top of the files Spark rewrote, checking silver against the source
   again.

From the CI log (warnings and Spark progress bars left out):

```
== compaction (rewrite_data_files)
bronze.order_changes before: 9 data files (spec 0: 5, spec 1: 4), 10 snapshots
bronze.order_changes: rewrote 9 files into 3
silver.orders before: 10 data files (spec 0: 10), 18 snapshots
silver.orders: rewrote 10 files into 2
gold.daily_sales: rewrote 0 files into 0

== expire snapshots, keeping the current one and anything tagged
bronze.order_changes: deleted 10 data files, 10 manifests, 10 manifest lists
silver.orders: deleted 33 data files, 23 manifests, 17 manifest lists
gold.daily_sales: deleted 7 data files, 13 manifests, 13 manifest lists

== orphan files older than two days (dry run first)
  would delete file:/home/runner/work/.../silver/orders/data/order_ts_month=2026-12/00000-0-crashed-writer.parquet
ok: dry run finds only the planted file
ok: orphan file deleted

== PyIceberg after Spark's maintenance
ok: bronze.order_changes: same rows as before; now 3 data files (spec 1: 3), 1 snapshots
ok: silver.orders: same rows as before; now 2 data files (spec 0: 2), 2 snapshots
ok: gold.daily_sales: same rows as before; now 2 data files (spec 0: 2), 2 snapshots
ok: tag close-2026-11 still readable

== one more batch through the pipeline, on top of Spark's files
batch 9: 156 events landed, 3 replayed and 3 duplicate skipped -> 55 new, 74 updated, 5 deleted; silver has 518 rows
ok: silver matches the source after batch 9 (518 orders)
```

Compaction also finished bronze's partition change. `rewrite_data_files` writes into the
table's current spec, so the five monthly files from before the switch came out daily. The
33 data files deleted by expiry in silver include the ones from batch 4's failed attempt, which
no branch referenced any more.

Spark refuses `remove_orphan_files` with a cutoff under 24 hours, because a younger file could
belong to a write that hasn't committed yet. So the planted file is backdated three days and
the cutoff is two days.

## Tests

71 tests, `pytest -q`, about a minute. The ones doing the most work:

- silver matches the source table row for row after each of eight batches;
- time travel to batch 1, 3 and 6 gives the table as the source held it then, and old snapshots
  read with the schema they were written with (no `coupon_code` before batch 4);
- a rerun changes no table's metadata; a run that died after bronze, or after silver but before
  gold, recovers;
- a bad batch stops the run with main untouched, and a reload of the fixed batch finishes it;
- audit catches duplicated rows, missing fields and status regressions; publish refuses when
  main or the branch moved;
- incremental gold equals a full rebuild, and a month whose orders were all deleted loses its
  rows;
- a tag keeps its snapshot through expiry.

## Not covered

- Local filesystem and a SQLite catalog only. Nothing here has run against S3 or GCS, or a REST,
  Glue or Nessie catalog.
- One writer. Conflicts are detected (publish refuses if main moved), but there's no retry and
  no running two pipelines at once.
- Spark only runs in CI. I didn't get Spark working on my Windows machine.
- Copy-on-write only, and small volumes (a few hundred orders). No performance testing.

On Windows: pass the warehouse to PyIceberg as a plain path, not a `file://` URI (PyIceberg turns
`file:///C:/x` into `/C:/x`). My machine's Smart App Control also blocked the native libraries in
pyarrow 26 and pyroaring 1.2. pyarrow 25.0.1 and pyroaring 1.1.0 worked.

## Layout

```
src/cdc_lakehouse/
  source.py     simulated orders table and its change feed
  tables.py     schemas, partition specs, the bronze partition change
  bronze.py     landing, reloading and reading raw events
  silver.py     collapse, type conversion, schema evolution, staging, audit checks
  wap.py        audit branches and publish
  gold.py       daily sales in DuckDB
  pipeline.py   runs it all; CLI
  history.py    log, time travel, diff, tags; CLI
  reconcile.py  silver vs. the source, row by row
scripts/run_demo.py
jobs/spark_maintenance.py
```
