"""
SCD Type 2 Processor
=====================
Slowly Changing Dimension Type 2 — keeps full history of every change.

The idea in plain English:
  - Every row ever written is kept forever
  - When something changes (e.g. customer moves address), the old row is
    "expired" (is_current = False, effective_end = now)
  - A new row is inserted with the new values (is_current = True)
  - Nothing is ever deleted — you can query the table at any point in time

Example: customer USR_001 moves from Toronto to Vancouver
  BEFORE:
    customer_id | address   | is_current | effective_start | effective_end
    USR_001     | Toronto   | True       | 2023-01-01      | NULL

  AFTER:
    customer_id | address   | is_current | effective_start | effective_end
    USR_001     | Toronto   | False      | 2023-01-01      | 2024-03-15   ← expired
    USR_001     | Vancouver | True       | 2024-03-15      | NULL         ← new current

How it works technically:
  1. Hash the tracked columns → record_hash
  2. Compare source hash vs target hash
  3. Match + hash_changed → expire old row, insert new
  4. No match → insert fresh row
  5. Match + hash_same → do nothing (no change)
"""

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, BooleanType, TimestampType
from delta.tables import DeltaTable

from src.config.config_loader import TableConfig

log = logging.getLogger(__name__)


class SCD2Processor:

    def __init__(self, spark: SparkSession, base_path: str):
        self.spark = spark
        self.base_path = base_path.rstrip("/")

    def _table_path(self, table_name: str) -> str:
        return f"{self.base_path}/{table_name}"

    def _add_hash(self, df: DataFrame, tracked_cols: list) -> DataFrame:
        """
        Add record_hash column — SHA-256 of all tracked column values.
        If any tracked column changes, the hash changes.
        Columns are sorted for determinism.
        """
        cols = sorted([c for c in tracked_cols if c in df.columns])
        if not cols:
            return df.withColumn("record_hash", F.lit("no_tracked_cols"))
        return df.withColumn(
            "record_hash",
            F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast(StringType()), F.lit("NULL")) for c in cols]), 256),
        )

    def _add_scd_columns(self, df: DataFrame) -> DataFrame:
        """Add effective_start, effective_end, is_current to source rows."""
        now = datetime.now(timezone.utc)
        return (
            df
            .withColumn("effective_start", F.lit(now).cast(TimestampType()))
            .withColumn("effective_end",   F.lit(None).cast(TimestampType()))
            .withColumn("is_current",      F.lit(True).cast(BooleanType()))
            .withColumn("pipeline_run_ts", F.lit(now).cast(TimestampType()))
        )

    def apply_scd2(self, source_df: DataFrame, table: TableConfig) -> dict:
        """
        Main entry point. Applies SCD Type 2 merge to Delta table.

        Returns a dict of stats: rows_inserted, rows_expired, rows_unchanged.
        """
        path = self._table_path(table.name)
        pk   = table.primary_key

        source_hashed = self._add_hash(source_df, table.tracked_columns)

        if not DeltaTable.isDeltaTable(self.spark, path):
            return self._initial_load(source_hashed, table, path)

        return self._incremental_merge(source_hashed, table, path)

    def _initial_load(self, source_df: DataFrame, table: TableConfig, path: str) -> dict:
        """First time — write everything as current rows."""
        log.info("Initial load: %s → %s", table.name, path)

        final_df = self._add_scd_columns(source_df)
        (
            final_df.write
            .format("delta")
            .option("dataChange", "true")
            .partitionBy("is_current")
            .save(path)
        )

        count = final_df.count()
        log.info("Initial load complete: %d rows written to %s", count, table.name)
        return {"rows_inserted": count, "rows_expired": 0, "rows_unchanged": 0}

    def _incremental_merge(self, source_df: DataFrame, table: TableConfig, path: str) -> dict:
        """
        Incremental merge using Delta Lake MERGE.

        Step 1: Expire changed rows in target
        Step 2: Insert new rows (both changed and new)
        """
        pk   = table.primary_key
        now  = datetime.now(timezone.utc)
        delta_table = DeltaTable.forPath(self.spark, path)

        # Count before
        before_count = delta_table.toDF().filter("is_current = true").count()

        # Step 1: Expire rows where PK matches but hash changed
        log.info("Step 1: expiring changed rows in %s", table.name)
        (
            delta_table.alias("target")
            .merge(
                source_df.alias("source"),
                f"target.{pk} = source.{pk} AND target.is_current = true"
            )
            .whenMatchedUpdate(
                condition="target.record_hash != source.record_hash",
                set={
                    "effective_end": F.lit(now).cast(TimestampType()),
                    "is_current":    F.lit(False),
                }
            )
            .execute()
        )

        # Step 2: Insert new current rows (changed + brand new)
        log.info("Step 2: inserting new/changed rows into %s", table.name)

        existing_current = delta_table.toDF().filter("is_current = true").select(pk, "record_hash")

        new_rows = (
            source_df
            .join(existing_current.withColumnRenamed(pk, f"_t_{pk}").withColumnRenamed("record_hash", "_t_hash"),
                  source_df[pk] == F.col(f"_t_{pk}"), how="left")
            .filter(
                F.col(f"_t_{pk}").isNull() |                          # brand new
                (F.col("record_hash") != F.col("_t_hash"))            # changed
            )
            .drop(f"_t_{pk}", "_t_hash")
        )

        new_rows_with_scd = self._add_scd_columns(new_rows)
        inserted_count = new_rows_with_scd.count()

        if inserted_count > 0:
            (
                new_rows_with_scd.write
                .format("delta")
                .mode("append")
                .save(path)
            )

        after_count = delta_table.toDF().filter("is_current = true").count()
        expired_count = before_count - (after_count - inserted_count)
        unchanged = before_count - max(0, expired_count)

        log.info(
            "%s merge complete: %d inserted, %d expired, %d unchanged",
            table.name, inserted_count, max(0, expired_count), max(0, unchanged),
        )

        return {
            "rows_inserted":  inserted_count,
            "rows_expired":   max(0, expired_count),
            "rows_unchanged": max(0, unchanged),
        }

    def apply_scd1(self, source_df: DataFrame, table: TableConfig) -> dict:
        """
        SCD Type 1 — append only (for immutable tables like transactions).
        No history, no expiry — just add new rows that don't exist yet.
        """
        path = self._table_path(table.name)
        pk   = table.primary_key
        now  = datetime.now(timezone.utc)

        source_with_ts = source_df.withColumn("pipeline_run_ts", F.lit(now).cast(TimestampType()))

        if not DeltaTable.isDeltaTable(self.spark, path):
            source_with_ts.write.format("delta").save(path)
            count = source_with_ts.count()
            return {"rows_inserted": count, "rows_expired": 0, "rows_unchanged": 0}

        delta_table = DeltaTable.forPath(self.spark, path)
        (
            delta_table.alias("target")
            .merge(source_with_ts.alias("source"), f"target.{pk} = source.{pk}")
            .whenNotMatchedInsertAll()
            .execute()
        )

        return {"rows_inserted": source_with_ts.count(), "rows_expired": 0, "rows_unchanged": 0}
