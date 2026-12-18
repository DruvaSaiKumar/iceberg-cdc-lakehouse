"""Table definitions, plus the one schema migration that was done by hand."""

from __future__ import annotations

from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, MonthTransform
from pyiceberg.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

BRONZE = "bronze.order_changes"
SILVER = "silver.orders"
GOLD = "gold.daily_sales"

# One row per change event, exactly as the connector delivered it. The row images stay as
# JSON text so a column added upstream never needs a bronze schema change.
BRONZE_SCHEMA = Schema(
    NestedField(1, "lsn", LongType(), required=True),
    NestedField(2, "op", StringType(), required=True),
    NestedField(3, "order_id", LongType(), required=True),
    NestedField(4, "changed_at", TimestamptzType(), required=True),
    NestedField(5, "before", StringType()),
    NestedField(6, "after", StringType()),
    NestedField(7, "batch_id", IntegerType(), required=True),
    NestedField(8, "ingested_at", TimestamptzType(), required=True),
)
BRONZE_SPEC = PartitionSpec(
    PartitionField(source_id=4, field_id=1000, transform=MonthTransform(), name="changed_at_month")
)

# Current state of every order. Business columns are optional on purpose: the source can send
# nulls, and it's the audit step's job to stop them, not a write error halfway through a batch.
SILVER_SCHEMA = Schema(
    NestedField(1, "order_id", LongType(), required=True),
    NestedField(2, "customer_id", LongType()),
    NestedField(3, "status", StringType()),
    NestedField(4, "order_ts", TimestamptzType()),
    NestedField(5, "updated_at", TimestamptzType()),
    NestedField(6, "order_total", DecimalType(12, 2)),
    NestedField(7, "item_count", IntegerType()),
    NestedField(8, "ship_state", StringType()),
    NestedField(9, "_lsn", LongType(), required=True, doc="source LSN of the version in this row"),
    NestedField(10, "_batch_id", IntegerType(), required=True),
    identifier_field_ids=[1],
)
SILVER_SPEC = PartitionSpec(
    PartitionField(source_id=4, field_id=1000, transform=MonthTransform(), name="order_ts_month")
)

GOLD_SCHEMA = Schema(
    NestedField(1, "order_date", DateType(), required=True),
    NestedField(2, "orders", LongType(), required=True),
    NestedField(3, "cancelled", LongType(), required=True),
    NestedField(4, "revenue", DecimalType(14, 2), required=True),
    NestedField(5, "refreshed_by_batch", IntegerType(), required=True),
)
GOLD_SPEC = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=MonthTransform(), name="order_date_month")
)


def create_tables(catalog: Catalog) -> None:
    for namespace in ("bronze", "silver", "gold"):
        catalog.create_namespace_if_not_exists(namespace)

    catalog.create_table_if_not_exists(BRONZE, BRONZE_SCHEMA, partition_spec=BRONZE_SPEC)

    silver = catalog.create_table_if_not_exists(SILVER, SILVER_SCHEMA, partition_spec=SILVER_SPEC)
    if silver.current_snapshot() is None:
        # Every write to silver goes through an audit branch, and a branch has to start from an
        # existing snapshot, so main gets an empty one to begin with.
        silver.append(silver.schema().as_arrow().empty_table())

    catalog.create_table_if_not_exists(GOLD, GOLD_SCHEMA, partition_spec=GOLD_SPEC)


def partition_bronze_by_day(catalog: Catalog) -> bool:
    """Switch bronze from monthly to daily partitions. Returns False if already done.

    Almost every read of bronze is "what changed for these orders yesterday" during an
    incident, and with monthly partitions that reads the whole month. Iceberg keeps the old
    spec for files already written, so nothing gets rewritten: old files stay monthly, new files
    are daily, and a filter on changed_at prunes both.
    """
    table = catalog.load_table(BRONZE)
    if any(f.name == "changed_at_day" for f in table.spec().fields):
        return False
    with table.update_spec() as spec:
        spec.remove_field("changed_at_month")
        spec.add_field("changed_at", DayTransform(), "changed_at_day")
    return True
