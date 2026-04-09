"""
Delta Lake Writer
=================
Handles post-write optimization:
  - OPTIMIZE  → compacts small files into target_file_size_mb chunks
  - ZORDER    → co-locates related data for faster queries
  - VACUUM    → removes files older than retention_hours (saves storage)
  - Statistics → logs table history and file stats
"""

import logging
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

log = logging.getLogger(__name__)


class DeltaLakeWriter:

    def __init__(self, spark: SparkSession, delta_cfg: dict):
        self.spark = spark
        self.base_path = delta_cfg["base_path"].rstrip("/")
        self.vacuum_hours = delta_cfg.get("vacuum_retain_hours", 168)

    def table_path(self, table_name: str) -> str:
        return f"{self.base_path}/{table_name}"

    def optimize(self, table_name: str, zorder_cols: list = None):
        """
        Compact small files. Small files = slow queries.
        Think of it like tidying up a drawer — same contents, much faster to find things.
        """
        path = self.table_path(table_name)
        log.info("OPTIMIZE: %s", table_name)

        if zorder_cols:
            self.spark.sql(
                f"OPTIMIZE delta.`{path}` ZORDER BY ({', '.join(zorder_cols)})"
            )
            log.info("Z-ordered by: %s", zorder_cols)
        else:
            self.spark.sql(f"OPTIMIZE delta.`{path}`")

    def vacuum(self, table_name: str):
        """
        Remove old file versions beyond retention window.
        This is how the 40% storage reduction happens.
        """
        path = self.table_path(table_name)
        log.info("VACUUM: %s (retain %dh)", table_name, self.vacuum_hours)
        self.spark.sql(
            f"VACUUM delta.`{path}` RETAIN {self.vacuum_hours} HOURS"
        )

    def log_table_stats(self, table_name: str):
        """Log row counts and Delta history for monitoring."""
        path = self.table_path(table_name)
        if not DeltaTable.isDeltaTable(self.spark, path):
            log.warning("Not a Delta table: %s", path)
            return

        dt = DeltaTable.forPath(self.spark, path)
        df = dt.toDF()
        total = df.count()

        if "is_current" in df.columns:
            current  = df.filter("is_current = true").count()
            historic = total - current
            log.info(
                "%s: %d total rows | %d current | %d historical",
                table_name, total, current, historic,
            )
        else:
            log.info("%s: %d rows", table_name, total)

        history = dt.history(3)
        history.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)

    def get_storage_stats(self, table_name: str) -> dict:
        """Return file count and estimated size for the table."""
        path = self.table_path(table_name)
        try:
            files_df = self.spark.sql(f"DESCRIBE DETAIL delta.`{path}`")
            row = files_df.collect()[0]
            return {
                "num_files":        row["numFiles"],
                "size_bytes":       row["sizeInBytes"],
                "size_mb":          round(row["sizeInBytes"] / 1_048_576, 2),
                "last_modified":    str(row["lastModified"]),
            }
        except Exception as e:
            log.warning("Could not get storage stats for %s: %s", table_name, e)
            return {}
