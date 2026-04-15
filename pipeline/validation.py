from pyspark.sql import DataFrame, functions as F

from pipeline.utils import LOGGER
from pipeline.preprocessing import explode_property_ids


def count_duplicate_property_ids(df: DataFrame) -> int:

    """
    args:
        df: the DataFrame to check for duplicate property_id values
    returns: 
        the count of property_id values that appear more than once in the DataFrame
    """
    duplicate_row = (
        df.groupBy("property_id")
        .count()
        .filter(F.col("count") > 1)
        .agg(F.count(F.lit(1)).alias("duplicate_count"))
        .first()
    )
    return int(duplicate_row["duplicate_count"])


def validate_processed_records(input_df: DataFrame, processed_df: DataFrame, label: str) -> None:
    
    """
    args:
        input_df: the raw input DataFrame
        processed_df: the DataFrame after preprocessing
        label: a string label for logging purposes
    returns: None
    Description:
        Validates the processed DataFrame by checking:
        - The count of output rows matches the count of distinct, non-null property_id values in
          the input DataFrame after exploding nested provider IDs
        - There are no duplicate property_id values in the processed DataFrame
        - There are no null values in the key fields used for merging (e.g. source and property_id) 
          after transformation
    """

    exploded_df = explode_property_ids(input_df).withColumn(
        "property_id", F.trim(F.col("property_id").cast("string"))
    )

    # reusable conditions
    valid_id = (F.col("property_id").isNotNull()) & (F.col("property_id") != "")
    invalid_id = ~valid_id  

    # Aggregate metrics
    exploded_metrics = exploded_df.agg(
        F.sum(F.when(invalid_id, 1).otherwise(0)).alias("null_or_blank_ids"),
        F.sum(F.when(valid_id, 1).otherwise(0)).alias("valid_rows"),
        F.countDistinct(F.when(valid_id, F.col("property_id"))).alias("expected_rows")
    ).first()

    # reusable condition
    null_key = F.col("source").isNull() | F.col("property_id").isNull()

    # Aggregate metrics
    processed_metrics = processed_df.agg(
    F.count(F.lit(1)).alias("output_rows"),
    F.countDistinct("property_id").alias("distinct_property_ids"),
    F.sum(F.when(null_key, 1).otherwise(0)).alias("null_key_rows")).first()

    input_rows = input_df.count()
    valid_rows = int(exploded_metrics["valid_rows"])
    expected_rows = int(exploded_metrics["expected_rows"])
    output_rows = int(processed_metrics["output_rows"])
    null_or_blank_ids = int(exploded_metrics["null_or_blank_ids"])
    duplicate_ids = valid_rows - expected_rows

    if output_rows != expected_rows:
        raise ValueError(
            f"{label}: output row count {output_rows} does not match expected distinct IDs {expected_rows}"
        )

    duplicate_count = count_duplicate_property_ids(processed_df)
    if duplicate_count != 0:
        raise ValueError(f"{label}: duplicate property_id values remain after preprocessing")

    null_key_rows = int(processed_metrics["null_key_rows"])
    if null_key_rows != 0:
        raise ValueError(f"{label}: found {null_key_rows} rows with null key fields after transformation")

    LOGGER.info("%s input rows: %s", label, input_rows)
    LOGGER.info("%s valid exploded IDs: %s", label, valid_rows)
    LOGGER.info("%s output rows: %s", label, output_rows)
    LOGGER.info("%s null or blank IDs dropped: %s", label, null_or_blank_ids)
    LOGGER.info("%s duplicate IDs dropped: %s", label, duplicate_ids)
    for row in processed_df.groupBy("source").count().orderBy("source").collect():
        LOGGER.info("%s rows for %s: %s", label, row["source"], row["count"])
 

def validate_changelog(changelog_df: DataFrame, existing_df: DataFrame, incoming_df: DataFrame) -> None:
    
    """
    args:
        changelog_df: the DataFrame containing the changelog
        existing_df: the DataFrame containing the existing records
        incoming_df: the DataFrame containing the incoming records
    returns: None

    Description:
        Validates the changelog output by checking:
        - There are no duplicate property_id values in the incoming_df before changelog generation
        - The total count of changelog records matches the sum of new and modified records
        - The count of new records in the changelog matches the count of property_id values that
            appear in incoming_df but not in existing_df  
    """
    
    if count_duplicate_property_ids(incoming_df) != 0:
        raise ValueError("Incremental dataset still contains duplicate property_id values before changelog generation")

    changelog_metrics = changelog_df.agg(
        F.count(F.lit(1)).alias("total_count"),
        F.sum(F.when(F.col("record_type") == "new", 1).otherwise(0)).alias("new_count"),
        F.sum(F.when(F.col("record_type") == "modified", 1).otherwise(0)).alias("modified_count"),
    ).first()

    new_count = int(changelog_metrics["new_count"])
    modified_count = int(changelog_metrics["modified_count"])
    total_count = int(changelog_metrics["total_count"])

    if total_count != new_count + modified_count:
        raise ValueError("Changelog counts are inconsistent with record_type classification")

    expected_new = incoming_df.select("property_id").join(
        existing_df.select("property_id"),
        on="property_id",
        how="left_anti",
    ).count()

    if new_count != expected_new:
        raise ValueError(f"Expected {expected_new} new records but changelog reported {new_count}")

    LOGGER.info("Changelog new records: %s", new_count)
    LOGGER.info("Changelog modified records: %s", modified_count)

 