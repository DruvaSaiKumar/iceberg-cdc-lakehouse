import pytest

from cdc_lakehouse.catalog import open_catalog
from cdc_lakehouse.tables import create_tables


@pytest.fixture
def catalog(tmp_path):
    cat = open_catalog(tmp_path / "lake")
    create_tables(cat)
    return cat
