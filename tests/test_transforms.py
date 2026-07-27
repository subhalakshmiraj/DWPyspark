import pytest
from pyspark.sql import SparkSession

from src.common.transforms import apply_transforms


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("transforms-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_filter_rename_audit(spark):
    df = spark.createDataFrame(
        [(1, "A", "Alice"), (2, "I", "Bob")],
        ["id", "status", "name"],
    )
    out = apply_transforms(
        df,
        [
            {"type": "filter", "expression": "status = 'A'"},
            {"type": "rename", "mapping": {"name": "customer_name"}},
            {"type": "add_audit_columns", "source_system": "test", "job_name": "unit"},
        ],
    )
    rows = out.collect()
    assert len(rows) == 1
    assert rows[0]["customer_name"] == "Alice"
    assert rows[0]["_source_system"] == "test"
    assert rows[0]["_job_name"] == "unit"
    assert "_ingested_at" in out.columns
