"""Opening the catalog.

Everything runs against PyIceberg's SQL catalog on a SQLite file, with table data in a local
warehouse directory. The catalog tables it creates (iceberg_tables, iceberg_namespace_properties)
are the same ones Iceberg's Java JdbcCatalog uses, which is how the Spark job in jobs/ opens the
same tables without any export step.
"""

from __future__ import annotations

import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

CATALOG_NAME = "lake"


def lake_root(root: str | os.PathLike | None = None) -> Path:
    return Path(root or os.environ.get("LAKE_ROOT", "data/lake")).resolve()


def open_catalog(root: str | os.PathLike | None = None) -> SqlCatalog:
    root = lake_root(root)
    warehouse = root / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    # Pass the warehouse as a plain path, not a file:// URI. On Windows PyIceberg turns
    # file:///C:/x into /C:/x and then can't find it; a bare drive-letter path works.
    return SqlCatalog(
        CATALOG_NAME,
        uri=f"sqlite:///{(root / 'catalog.db').as_posix()}",
        warehouse=str(warehouse),
    )
