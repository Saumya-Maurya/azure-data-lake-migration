"""
Source Extractor
================
Reads tables from PostgreSQL (simulating Oracle) via JDBC.

Two modes:
  full_load   — read entire table
  incremental — read only rows modified since last watermark

Parallel reads: partitions the table by the numeric partition_column
so Spark spawns N simultaneous JDBC connections for throughput.
"""

import logging
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from src.config.config_loader import TableConfig

log = logging.getLogger(__name__)


class SourceExtractor:

    def __init__(self, spark: SparkSession, source_cfg: dict):
        self.spark = spark
        self.jdbc_url = (
            f"jdbc:postgresql://{source_cfg['host']}:{source_cfg['port']}"
            f"/{source_cfg['database']}"
        )
        self.jdbc_props = {
            "user":     source_cfg["user"],
            "password": source_cfg["password"],
            "driver":   source_cfg["jdbc_driver"],
            "fetchsize": str(source_cfg.get("fetch_size", 10000)),
        }
        self.num_partitions = source_cfg.get("num_partitions", 4)

    def extract_full(self, table: TableConfig) -> DataFrame:
        """Read entire table with parallel JDBC partitioning."""
        log.info("Full extract: %s (partitions=%d)", table.name, self.num_partitions)

        df = (
            self.spark.read.jdbc(
                url=self.jdbc_url,
                table=table.name,
                column=table.partition_column,
                lowerBound=table.partition_lower_bound,
                upperBound=table.partition_upper_bound,
                numPartitions=self.num_partitions,
                properties=self.jdbc_props,
            )
        )

        count = df.count()
        log.info("Extracted %d rows from %s", count, table.name)
        return df

    def extract_incremental(
        self,
        table: TableConfig,
        watermark: datetime,
        updated_at_col: str = "updated_at",
    ) -> DataFrame:
        """
        Read only rows updated since the last watermark.
        Watermark = timestamp of the last successful pipeline run.
        """
        log.info(
            "Incremental extract: %s (since %s)",
            table.name,
            watermark.isoformat(),
        )

        query = (
            f"(SELECT * FROM {table.name} "
            f" WHERE {updated_at_col} > '{watermark.isoformat()}') AS t"
        )

        df = self.spark.read.jdbc(
            url=self.jdbc_url,
            table=query,
            properties=self.jdbc_props,
        )

        count = df.count()
        log.info("Incremental: %d changed rows from %s", count, table.name)
        return df

    def get_watermark(self, table_name: str, updated_at_col: str = "updated_at") -> datetime:
        """Read the MAX updated_at from source — used to set next watermark."""
        row = self.spark.read.jdbc(
            url=self.jdbc_url,
            table=f"(SELECT MAX({updated_at_col}) AS max_ts FROM {table_name}) AS t",
            properties=self.jdbc_props,
        ).collect()[0]
        return row["max_ts"]
