"""
Tests for SCD Type 2 processor.

Run: pytest tests/ -v
"""

import pytest
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType

from src.transform.scd_processor import SCD2Processor
from src.config.config_loader import TableConfig


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .appName("test")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")
        .getOrCreate()
    )


@pytest.fixture
def tmp_path_str(tmp_path):
    return str(tmp_path)


@pytest.fixture
def customer_table():
    return TableConfig(
        name="test_customers",
        primary_key="customer_id",
        partition_column="customer_id",
        partition_lower_bound=1,
        partition_upper_bound=1000,
        tracked_columns=["email", "tier", "annual_spend"],
        scd_type=2,
    )


def make_customers(spark, rows):
    schema = StructType([
        StructField("customer_id",  LongType(),   False),
        StructField("email",        StringType(),  True),
        StructField("tier",         StringType(),  True),
        StructField("annual_spend", DoubleType(),  True),
    ])
    return spark.createDataFrame(rows, schema)


class TestInitialLoad:
    def test_writes_all_rows_as_current(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)
        source = make_customers(spark, [
            (1, "alice@example.com", "standard", 1000.0),
            (2, "bob@example.com",   "gold",     5000.0),
        ])
        stats = proc.apply_scd2(source, customer_table)

        assert stats["rows_inserted"] == 2
        assert stats["rows_expired"] == 0

        from delta.tables import DeltaTable
        df = DeltaTable.forPath(spark, proc._table_path("test_customers")).toDF()
        assert df.count() == 2
        assert df.filter("is_current = true").count() == 2
        assert df.filter("effective_end IS NOT NULL").count() == 0


class TestIncrementalMerge:
    def test_unchanged_rows_stay_current(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)
        source = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])
        proc.apply_scd2(source, customer_table)

        stats = proc.apply_scd2(source, customer_table)  # same data again
        assert stats["rows_inserted"] == 0

    def test_changed_row_expires_old_inserts_new(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)

        v1 = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])
        proc.apply_scd2(v1, customer_table)

        v2 = make_customers(spark, [(1, "alice@example.com", "gold", 8000.0)])
        stats = proc.apply_scd2(v2, customer_table)

        assert stats["rows_inserted"] >= 1

        from delta.tables import DeltaTable
        df = DeltaTable.forPath(spark, proc._table_path("test_customers")).toDF()
        current_rows = df.filter("is_current = true")
        assert current_rows.count() == 1
        assert current_rows.collect()[0]["tier"] == "gold"

        expired_rows = df.filter("is_current = false")
        assert expired_rows.count() == 1
        assert expired_rows.collect()[0]["tier"] == "standard"
        assert expired_rows.collect()[0]["effective_end"] is not None

    def test_new_row_inserted(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)

        v1 = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])
        proc.apply_scd2(v1, customer_table)

        v2 = make_customers(spark, [
            (1, "alice@example.com", "standard", 1000.0),
            (2, "bob@example.com",   "gold",     5000.0),   # new
        ])
        stats = proc.apply_scd2(v2, customer_table)
        assert stats["rows_inserted"] >= 1


class TestHashLogic:
    def test_hash_changes_when_tracked_col_changes(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)
        r1 = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])
        r2 = make_customers(spark, [(1, "alice@example.com", "gold",     1000.0)])

        h1 = proc._add_hash(r1, customer_table.tracked_columns).collect()[0]["record_hash"]
        h2 = proc._add_hash(r2, customer_table.tracked_columns).collect()[0]["record_hash"]
        assert h1 != h2

    def test_hash_stable_when_nothing_changes(self, spark, tmp_path_str, customer_table):
        proc = SCD2Processor(spark, tmp_path_str)
        r1 = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])
        r2 = make_customers(spark, [(1, "alice@example.com", "standard", 1000.0)])

        h1 = proc._add_hash(r1, customer_table.tracked_columns).collect()[0]["record_hash"]
        h2 = proc._add_hash(r2, customer_table.tracked_columns).collect()[0]["record_hash"]
        assert h1 == h2
