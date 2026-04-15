
from pyspark.sql import DataFrame, functions as F


def comparison_columns(df: DataFrame) -> list[str]:
    return [column for column in df.columns if column != "processed_at"]


def generate_changelog(existing_df: DataFrame, incoming_df: DataFrame) -> DataFrame:

    """
    args:
        existing_df: the previously processed, representing the current state
        incoming_df: the newly processed, representing the proposed new state

    returns:
        a DataFrame with one row per property_id that is new or modified in the incoming_df,
        including the old and new record values
    """
    
    compare_cols = comparison_columns(incoming_df)
    existing_prepared_df = existing_df.select(*compare_cols).select(
        "property_id",
        F.col("lastUpdated").alias("existing_last_updated"),
        F.to_json(F.struct(*[F.col(column) for column in compare_cols])).alias("old_record"),
    )
    incoming_prepared_df = incoming_df.select(*compare_cols)

    joined_df = incoming_prepared_df.join(existing_prepared_df, on="property_id", how="left")

    new_records_df = joined_df.filter(F.col("existing_last_updated").isNull()).withColumn(
        "record_type", F.lit("new")
    )
    modified_records_df = joined_df.filter(
        F.col("existing_last_updated").isNotNull()
        & F.col("lastUpdated").isNotNull()
        & (F.col("lastUpdated") > F.col("existing_last_updated"))
    ).withColumn("record_type", F.lit("modified"))

    changelog_df = new_records_df.unionByName(modified_records_df)
    return changelog_df.select(
        "source",
        "property_id",
        "record_type",
        F.col("lastUpdated").alias("changed_at"),
        F.to_json(F.struct(*[F.col(column) for column in compare_cols])).alias("new_record"),
        "old_record",
    )
