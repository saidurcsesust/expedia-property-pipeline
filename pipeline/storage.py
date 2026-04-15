"""Storage helpers for Parquet outputs, Iceberg operations, and OpenSearch sync."""

from pyspark.sql import DataFrame, SparkSession

from pipeline.config import (
    CHANGELOG_OUTPUT_PATH,
)
from pipeline.utils import LOGGER, iceberg_table_name


def write_parquet(df: DataFrame, path: str) -> None:
    LOGGER.info("Writing parquet output to %s", path)
    df.write.mode("overwrite").parquet(path)


def write_changelog(df: DataFrame) -> None:
    write_parquet(df, CHANGELOG_OUTPUT_PATH)


def iceberg_table_exists(spark: SparkSession) -> bool:
    return spark.catalog.tableExists(iceberg_table_name())


def write_initial_to_iceberg(spark: SparkSession, df: DataFrame) -> None:
    """
    args:
        spark: the Spark session
        df: the DataFrame to write to Iceberg
    returns: None
    """
    staging_view = "initial_staging_records"
    df.createOrReplaceTempView(staging_view)
    if not iceberg_table_exists(spark):
        LOGGER.info("Creating Iceberg table %s", iceberg_table_name())
        spark.sql(
            f"""
            CREATE TABLE {iceberg_table_name()}
            USING iceberg
            PARTITIONED BY (source)
            TBLPROPERTIES ('write.format.default' = 'parquet')
            AS SELECT * FROM {staging_view}
            """
        )
    else:
        LOGGER.info("Iceberg table %s already exists; skipping bootstrap create", iceberg_table_name())


def merge_into_iceberg(spark: SparkSession, df: DataFrame) -> None:
    """
    args:
        spark: the Spark session
        df: the DataFrame to merge into Iceberg
    returns: None
    """
    staging_view = "incremental_staging_records"
    df.createOrReplaceTempView(staging_view)
    columns = df.columns
    update_clause = ", ".join([f"target.{column} = source.{column}" for column in columns if column != "property_id"])
    insert_columns = ", ".join(columns)
    insert_values = ", ".join([f"source.{column}" for column in columns])

    LOGGER.info("Merging incremental records into %s", iceberg_table_name())
    spark.sql(
        f"""
        MERGE INTO {iceberg_table_name()} AS target
        USING {staging_view} AS source
        ON target.property_id = source.property_id
        WHEN MATCHED AND (
            target.lastUpdated IS NULL
            OR (source.lastUpdated IS NOT NULL AND source.lastUpdated > target.lastUpdated)
        ) THEN UPDATE SET {update_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})
        """

    )


