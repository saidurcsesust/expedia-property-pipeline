
from pyspark.sql import SparkSession

from pipeline.changelog import generate_changelog
from pipeline.config import (
    INCREMENTAL_INPUT_PATH,
    INITIAL_INPUT_PATH,

    OPENSEARCH_CHANGELOG_INDEX,
    OPENSEARCH_INDEX,

    DYNAMODB_CHANGELOG_TABLE,
    DYNAMODB_SINGLE_ID_TABLE,
)
from pipeline.storage import (
    merge_into_iceberg,
    write_changelog,
    write_initial_to_iceberg,
)
from pipeline.opensearch import (
    ensure_index,
    write_to_opensearch,
    CHANGELOG_OPENSEARCH_MAPPING,
    OPENSEARCH_MAPPING,
)
from pipeline.transformation import process_records 
from pipeline.validation import validate_changelog, validate_processed_records
from pipeline.utils import read_jsonl
from pipeline.dynamodb import (
    ensure_dynamodb_table,
    write_dataframe_to_dynamodb,
)

DYNAMODB_PARTITION_KEY = "property_id"


def run_pipeline(spark: SparkSession) -> None:
    """
     args:
        spark: the active SparkSession with Iceberg extensions configured
    returns:
        None

    Description:
        Orchestrates the end-to-end data processing pipeline, including:
        - Reading the initial and incremental JSONL snapshots from disk
        - Processing both snapshots with the shared transformation logic
        - Writing the initial processed snapshot to a new Iceberg table
        - Validating the changelog for expected record types and counts
        - Merging the incremental processed snapshot into the existing Iceberg table using a merge strategy 
        - Ensuring the DynamoDB table exists and writing both snapshots to DynamoDB
        - Ensuring the OpenSearch index exists and applying any necessary mapping updates, then writing both snapshots to OpenSearch using the appropriate write modes and operations.

    """ 

    df_1 = read_jsonl(spark, INITIAL_INPUT_PATH).persist()
    df_2 = read_jsonl(spark, INCREMENTAL_INPUT_PATH).persist()

    processed_df_1 = process_records(df_1)
    validate_processed_records(df_1, processed_df_1, "Initial snapshot")
    write_initial_to_iceberg(spark, processed_df_1)
   
    # write to DynamoDB
    ensure_dynamodb_table(DYNAMODB_SINGLE_ID_TABLE, DYNAMODB_PARTITION_KEY)
    write_dataframe_to_dynamodb(processed_df_1, DYNAMODB_SINGLE_ID_TABLE, [DYNAMODB_PARTITION_KEY])
    
    # write to OpenSearch
    ensure_index(OPENSEARCH_INDEX, OPENSEARCH_MAPPING)
    write_to_opensearch(processed_df_1,OPENSEARCH_INDEX, "property_id", mode="append", operation="index")

    processed_df_2 = process_records(df_2)
    validate_processed_records(df_2, processed_df_2, "Incremental snapshot")

    changelog_df = generate_changelog(processed_df_1, processed_df_2)
 
    validate_changelog(changelog_df, processed_df_1, processed_df_2)
    write_changelog(changelog_df)

    # write changelog to DynamoDB
    ensure_dynamodb_table(DYNAMODB_CHANGELOG_TABLE, DYNAMODB_PARTITION_KEY)
    write_dataframe_to_dynamodb(changelog_df, DYNAMODB_CHANGELOG_TABLE, [DYNAMODB_PARTITION_KEY])

    # write changelog to OpenSearch
    ensure_index(OPENSEARCH_CHANGELOG_INDEX, CHANGELOG_OPENSEARCH_MAPPING)
    write_to_opensearch(changelog_df, OPENSEARCH_CHANGELOG_INDEX, "property_id",mode="append", operation="index")
   
    merge_into_iceberg(spark, processed_df_2)


    df_1.unpersist()
    df_2.unpersist()
