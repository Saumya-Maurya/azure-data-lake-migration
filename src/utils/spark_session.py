"""
Spark session factory.
Configures Delta Lake, JDBC connectivity, and performance settings.
"""

from pyspark.sql import SparkSession


def create_spark_session(app_name: str = "AzureDataLakeMigration") -> SparkSession:
    """
    Build a SparkSession configured for:
    - Delta Lake (delta-spark 2.4.0 / Spark 3.4)
    - PostgreSQL JDBC reads
    - ZSTD compression
    - Local mode (4 cores)
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config(
            "spark.jars.packages",
            "io.delta:delta-core_2.12:2.4.0,"
            "org.postgresql:postgresql:42.6.0"
        )
        .getOrCreate()
    )
