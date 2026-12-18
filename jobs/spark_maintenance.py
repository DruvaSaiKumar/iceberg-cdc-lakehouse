"""Spark maintenance on the tables the Python pipeline wrote.

    python jobs/spark_maintenance.py --lake data/lake

Spark opens the same SQLite catalog through Iceberg's JdbcCatalog. It first checks that it reads
exactly what PyIceberg reads, then does the maintenance PyIceberg 0.12 can't: compaction,
snapshot expiry that deletes the files nothing references any more, and orphan file cleanup.
Afterwards PyIceberg reads every table again and has to get the same rows back, and one more
batch goes through the pipeline on top of the files Spark rewrote.

This only runs in CI (.github/workflows/ci.yml). I haven't got Spark running on Windows.
"""

from __future__ import annotations

import argparse
import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

from cdc_lakehouse import pipeline
from cdc_lakehouse.catalog import CATALOG_NAME, lake_root, open_catalog
from cdc_lakehouse.reconcile import differences
from cdc_lakehouse.source import OrdersSource, write_batch
from cdc_lakehouse.tables import BRONZE, GOLD, SILVER

ICEBERG_VERSION = "1.11.0"
PACKAGES = (
    f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION},"
    "org.xerial:sqlite-jdbc:3.49.1.0"
)
TABLES = (BRONZE, SILVER, GOLD)
TAG = "close-2026-11"


def spark_session(root: Path) -> SparkSession:
    cat = f"spark.sql.catalog.{CATALOG_NAME}"
    return (
        SparkSession.builder.master("local[2]")
        .appName("iceberg-maintenance")
        .config("spark.jars.packages", PACKAGES)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"{cat}.uri", f"jdbc:sqlite:{(root / 'catalog.db').as_posix()}")
        .config(f"{cat}.warehouse", str(root / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def check(ok: bool, message: str) -> None:
    if not ok:
        raise SystemExit(f"FAILED: {message}")
    print(f"ok: {message}")


def _canonical(value):
    # Spark returns naive datetimes in the session time zone (UTC here); PyIceberg's are aware.
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def pyiceberg_rows(catalog, name: str, snapshot_id: int | None = None):
    arrow = catalog.load_table(name).scan(snapshot_id=snapshot_id).to_arrow()
    columns = arrow.column_names
    rows = [tuple(_canonical(r[c]) for c in columns) for r in arrow.to_pylist()]
    return columns, sorted(rows, key=repr)


def spark_rows(spark: SparkSession, name: str, columns: list[str], version: str | None = None):
    sql = f"select {', '.join(f'`{c}`' for c in columns)} from {CATALOG_NAME}.{name}"
    if version:
        sql += f" version as of '{version}'"
    rows = [tuple(_canonical(v) for v in row) for row in spark.sql(sql).collect()]
    return sorted(rows, key=repr)


def file_counts(catalog, name: str) -> str:
    table = catalog.load_table(name)
    files = table.inspect.files().to_pylist()
    specs = sorted({f["spec_id"] for f in files})
    per_spec = ", ".join(f"spec {s}: {sum(f['spec_id'] == s for f in files)}" for s in specs)
    return f"{len(files)} data files ({per_spec}), {len(table.snapshots())} snapshots"


def local_path(location: str) -> Path:
    return Path(location.removeprefix("file://").removeprefix("file:"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, default=None)
    args = parser.parse_args(argv)
    root = lake_root(args.lake)
    catalog = open_catalog(root)
    spark = spark_session(root)
    spark.sparkContext.setLogLevel("WARN")

    print("\n== Spark reads exactly what PyIceberg reads")
    before = {}
    for name in TABLES:
        columns, rows = pyiceberg_rows(catalog, name)
        check(spark_rows(spark, name, columns) == rows, f"{name}: same {len(rows)} rows")
        main_ref = spark.sql(
            f"select snapshot_id from {CATALOG_NAME}.{name}.refs where name = 'main'"
        ).first()[0]
        check(
            main_ref == catalog.load_table(name).current_snapshot().snapshot_id,
            f"{name}: same main snapshot",
        )
        before[name] = (columns, rows)
    gold = catalog.load_table(GOLD)
    columns, at_close = pyiceberg_rows(catalog, GOLD, gold.snapshot_by_name(TAG).snapshot_id)
    check(
        spark_rows(spark, GOLD, columns, version=TAG) == at_close,
        f"{GOLD} version as of '{TAG}' matches",
    )

    print("\n== a data file nobody committed, left by a writer that died three days ago")
    some_file = catalog.load_table(SILVER).inspect.files().to_pylist()[0]["file_path"]
    orphan = local_path(some_file).with_name("00000-0-crashed-writer.parquet")
    shutil.copy(local_path(some_file), orphan)
    three_days_ago = (datetime.now(UTC) - timedelta(days=3)).timestamp()
    os.utime(orphan, (three_days_ago, three_days_ago))
    print(f"wrote {orphan}")

    print("\n== compaction (rewrite_data_files)")
    for name in TABLES:
        print(f"{name} before: {file_counts(catalog, name)}")
        result = spark.sql(
            f"call {CATALOG_NAME}.system.rewrite_data_files("
            f"table => '{CATALOG_NAME}.{name}', options => map('min-input-files', '2'))"
        ).first()
        print(
            f"{name}: rewrote {result.rewritten_data_files_count} files into "
            f"{result.added_data_files_count}"
        )

    print("\n== expire snapshots, keeping the current one and anything tagged")
    cutoff = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    for name in TABLES:
        result = spark.sql(
            f"call {CATALOG_NAME}.system.expire_snapshots(table => '{CATALOG_NAME}.{name}', "
            f"older_than => timestamp '{cutoff}', retain_last => 1)"
        ).first()
        print(
            f"{name}: deleted {result.deleted_data_files_count} data files, "
            f"{result.deleted_manifest_files_count} manifests, "
            f"{result.deleted_manifest_lists_count} manifest lists"
        )

    print("\n== orphan files older than two days (dry run first)")
    # Spark won't go below 24 hours: a younger file could belong to a write still in progress.
    two_days_ago = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y-%m-%d %H:%M:%S")
    orphan_sql = (
        f"call {CATALOG_NAME}.system.remove_orphan_files(table => '{CATALOG_NAME}.{SILVER}', "
        f"older_than => timestamp '{two_days_ago}'{{}})"
    )
    found = [r[0] for r in spark.sql(orphan_sql.format(", dry_run => true")).collect()]
    for location in found:
        print(f"  would delete {location}")
    check([local_path(f) for f in found] == [orphan], "dry run finds only the planted file")
    spark.sql(orphan_sql.format(""))
    check(not orphan.exists(), "orphan file deleted")
    spark.stop()

    print("\n== PyIceberg after Spark's maintenance")
    catalog = open_catalog(root)
    for name in TABLES:
        columns, rows = pyiceberg_rows(catalog, name)
        check(
            columns == before[name][0] and rows == before[name][1],
            f"{name}: same rows as before; now {file_counts(catalog, name)}",
        )
    gold = catalog.load_table(GOLD)
    check(
        pyiceberg_rows(catalog, GOLD, gold.snapshot_by_name(TAG).snapshot_id)[1] == at_close,
        f"tag {TAG} still readable",
    )

    print("\n== one more batch through the pipeline, on top of Spark's files")
    src = OrdersSource()  # same seed as the demo, so batches 1-8 come out identical
    for _ in range(8):
        src.next_batch()
    landing = root.parent / "landing"
    write_batch(src.next_batch(), landing)
    pipeline.run(catalog, landing, on_batch=print)
    problems = differences(catalog.load_table(SILVER), src.state())
    check(problems == [], f"silver matches the source after batch 9 ({len(src.state())} orders)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
