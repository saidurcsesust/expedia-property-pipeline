INITIAL_INPUT_PATH = "data/expedia-lodging-listings-en_us-3-all.jsonl"
INCREMENTAL_INPUT_PATH = "data/expedia-lodging-listings-en_us-4-all.jsonl"
PROCESSED_BASE_PATH = "data/processed/expedia-single-id"
CHANGELOG_OUTPUT_PATH = "data/changelog/expedia-single-id"
ICEBERG_WAREHOUSE = "data/warehouse"
ICEBERG_CATALOG = "local"
ICEBERG_TABLE_NAME = "expedia_single_id"
ICEBERG_PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"

OPENSEARCH_HOST = "localhost"
OPENSEARCH_PORT = "9200"
OPENSEARCH_INDEX = "single_id"
OPENSEARCH_CHANGELOG_INDEX = "single_id_changelog"
OPENSEARCH_SPARK_PACKAGE = "org.opensearch.client:opensearch-spark-40_2.13:2.0.0"

DYNAMODB_HOST = "127.0.0.1"
DYNAMODB_PORT = "8000"

DYNAMODB_SINGLE_ID_TABLE = "single_id"
DYNAMODB_CHANGELOG_TABLE = "single_id_changelog"
SPARK_PACKAGES = ",".join(
    package
    for package in (ICEBERG_PACKAGES, OPENSEARCH_SPARK_PACKAGE)
    if package
)

SOURCES = ("expedia", "vrbo")
INITIAL_OUTPUT_PATH = f"{PROCESSED_BASE_PATH}/initial"
INCREMENTAL_OUTPUT_PATH = f"{PROCESSED_BASE_PATH}/incremental"
CURRENT_OUTPUT_PATH = f"{PROCESSED_BASE_PATH}/current"
MERGED_OUTPUT_PATH = f"{PROCESSED_BASE_PATH}/merged"
