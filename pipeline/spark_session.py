"""Spark session builder with Iceberg and OpenSearch configuration."""

from pyspark.sql import SparkSession

from pipeline.config import (
    ICEBERG_CATALOG,
    ICEBERG_WAREHOUSE,
    SPARK_PACKAGES,
)


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("multi-id-pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", ICEBERG_WAREHOUSE)
        .config("spark.sql.warehouse.dir", ICEBERG_WAREHOUSE)
        .config("spark.jars.packages", SPARK_PACKAGES)
    )

    return builder.getOrCreate()
