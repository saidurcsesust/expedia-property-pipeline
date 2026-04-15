# Multi-ID Data Pipeline

This project processes Expedia lodging JSONL snapshots with PySpark, expands multi-provider property IDs into single-ID records, validates the transformed output, generates a changelog for incremental updates using `last_updated`, writes snapshot data to Iceberg, stores the changelog as Parquet, and can also index the processed records into OpenSearch.

## Project Structure

- `multi_id_pipeline.py`: entrypoint that creates the Spark session and runs the pipeline
- `pipeline/config.py`: environment-driven paths and runtime configuration
- `pipeline/spark_session.py`: Spark session builder with Iceberg configuration
- `pipeline/preprocessing.py`: explodes `propertyId` into one row per provider ID and keeps `property_id` as the row key
- `pipeline/transformation.py`: standardizes fields and selects the final output schema
- `pipeline/validation.py`: validates transformed snapshots and changelog counts
- `pipeline/changelog.py`: identifies new and modified records for incremental loads
- `pipeline/orchestration.py`: runs the initial load and incremental merge flow
- `pipeline/storage.py`: parquet helpers, Iceberg table operations, and OpenSearch index/write helpers

## How The Pipeline Works

### 1. Initial snapshot

The pipeline reads `INITIAL_INPUT_PATH`, preprocesses and transforms the data, validates the output, then writes the snapshot to one storage target:

- `INITIAL_OUTPUT_PATH` when running in Parquet mode
- the Iceberg table when Iceberg is enabled

The same snapshot is not written to both formats.

### 2. Incremental snapshot

The pipeline reads `INCREMENTAL_INPUT_PATH`, preprocesses and transforms the data, validates the output, then writes the incremental snapshot to one storage target:

- `INCREMENTAL_OUTPUT_PATH` when running in Parquet mode
- the Iceberg table through `MERGE` when Iceberg is enabled

It then compares incoming rows against existing rows by `property_id` and `lastUpdated`, validates the changelog, and writes:

- `CHANGELOG_OUTPUT_PATH`

### 3. Optional OpenSearch sync

When `OPENSEARCH_ENABLED=true`, the pipeline also:

- creates the target index if it does not already exist
- applies an explicit mapping for the processed schema
- writes the initial processed snapshot to OpenSearch using the Spark DataFrame writer
- indexes the incremental processed snapshot into the same OpenSearch index using `property_id` as the document `_id`

### 4. Local DynamoDB sync

The pipeline also writes the processed records into local DynamoDB:

- creates the table if it does not already exist
- uses `property_id` as the DynamoDB partition key
- inserts processed rows from the Spark processing layer in batches

## Preprocessing Logic

Input rows may contain multiple provider IDs inside `propertyId`, such as:

- `expedia`
- `vrbo`

The preprocessing step:

- converts the nested `propertyId` struct into a Spark map
- explodes that map into one row per provider-specific ID
- trims and filters invalid IDs
- keeps `property_id` as the comparison key
- removes duplicates by `property_id`

## Transformation Output

The final dataset keeps the following fields:

- `source`
- `property_id`
- `inventory_source`
- `country`
- `last_updated`
- `star_rating`
- `property_type_id`
- `property_type_name`
- `reference_price`
- `reference_price_currency`
- `instant_book`
- `is_bookable`
- `brand_id`
- `brand_name`
- `chain_id`
- `chain_name`
- `processed_at`


## Configuration

All runtime configuration is defined in `pipeline/config.py` and can be overridden with environment variables.

Important variables:

- `INITIAL_INPUT_PATH`
- `INCREMENTAL_INPUT_PATH`
- `PROCESSED_BASE_PATH`
- `CHANGELOG_OUTPUT_PATH`
- `ICEBERG_WAREHOUSE`
- `ICEBERG_CATALOG`
- `ICEBERG_TABLE_NAME`
- `ICEBERG_PACKAGES`
- `OPENSEARCH_ENABLED`
- `OPENSEARCH_HOST`
- `OPENSEARCH_PORT`
- `OPENSEARCH_INDEX`
- `OPENSEARCH_SPARK_PACKAGE`
- `DYNAMODB_HOST`
- `DYNAMODB_PORT`
- `DYNAMODB_TABLE_NAME`

Derived parquet output paths:

- `data/processed/expedia-single-id/initial`
- `data/processed/expedia-single-id/incremental`
- `data/changelog/expedia-single-id`


Install dependencies:

```bash
pip install -r requirements.txt
```

## Run Local Services With Docker

Start local OpenSearch, OpenSearch Dashboards, DynamoDB, and DynamoDB Admin containers:

```bash
docker compose up -d
```

Check that OpenSearch is reachable:

```bash
curl http://localhost:9200
```

Open OpenSearch Dashboards in a browser:

```bash
http://localhost:5601
```

Check that DynamoDB Local is reachable:

```bash
curl http://localhost:8000
```

Open DynamoDB Admin in a browser:

```bash
http://localhost:8001
```

List DynamoDB tables from Python:

```bash
python3 -c "import boto3; print(boto3.client('dynamodb', endpoint_url='http://localhost:8000', region_name='us-east-1', aws_access_key_id='local', aws_secret_access_key='local').list_tables())"
```

Describe the local table:

```bash
python3 -c "import boto3; print(boto3.client('dynamodb', endpoint_url='http://localhost:8000', region_name='us-east-1', aws_access_key_id='local', aws_secret_access_key='local').describe_table(TableName='single_id'))"
```

Stop it when finished:

```bash
docker compose down
```

If you want to remove the indexed data volume too:

```bash
docker compose down -v
```

## Run The Pipeline

Default run:

```bash
python multi_id_pipeline.py
```

Run with OpenSearch enabled:

```bash
OPENSEARCH_ENABLED=true \
OPENSEARCH_HOST=localhost \
OPENSEARCH_PORT=9200 \
OPENSEARCH_INDEX=expedia_single_id \
python3 multi_id_pipeline.py
```
