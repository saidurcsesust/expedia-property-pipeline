"""Local DynamoDB table management and write helpers."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pyspark.sql import DataFrame

from pipeline.config import (
    DYNAMODB_HOST,
    DYNAMODB_PORT,
)
from pipeline.utils import LOGGER


DYNAMODB_PARTITION_KEY = "property_id"


def _resource():
    return boto3.resource(
        "dynamodb",
        endpoint_url=f"http://{DYNAMODB_HOST}:{DYNAMODB_PORT}",
        region_name="us-east-1",
        aws_access_key_id="local",
        aws_secret_access_key="local",
        config=Config(
            connect_timeout=3,
            read_timeout=5,
            retries={"max_attempts": 1},
        ),
    )


def ensure_dynamodb_table(table_name: str, partition_key: str) -> None:

    """
    args: None
    returns: None
    Description:
        Ensures the DynamoDB table exists, creating it if necessary. Uses a simple key schema with "property_id" as the partition key. 
    """


    dynamodb = _resource()

    try:
        table = dynamodb.Table(table_name)
        table.load()
        LOGGER.info("DynamoDB table %s already exists", table_name)
        return
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code != "ResourceNotFoundException":
            raise RuntimeError(f"Failed to check DynamoDB table {table_name}") from exc

    LOGGER.info("Creating DynamoDB table %s", table_name)
    table = dynamodb.create_table(
        TableName=table_name,
        KeySchema=[
            {
                "AttributeName": partition_key,
                "KeyType": "HASH",
            }
        ],
        AttributeDefinitions=[
            {
                "AttributeName": partition_key,
                "AttributeType": "S",
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()



def _normalize_value(value: object) -> object:

    """
    args: 
        value: the value to normalize for DynamoDB storage
    returns:
        the normalized value, with types converted as follows:
        - None: remains None (DynamoDB NULL)
        - bool: remains bool (DynamoDB BOOL)
        - int: converted to Decimal (DynamoDB Number)
        - float: converted to Decimal (DynamoDB Number)
        - Decimal: remains Decimal (DynamoDB Number)
        - datetime/date: converted to ISO 8601 string (DynamoDB String)
        - other types: converted to string (DynamoDB String)
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def _normalize_item(item: dict[str, object], required_keys: set[str] | None = None) -> dict[str, object]:
    result = {}
    required_keys = required_keys or set()

    for key, value in item.items():
        if value is not None or key in required_keys:
            result[key] = _normalize_value(value)
            
    return result


def write_dataframe_to_dynamodb(
    df: DataFrame,
    table_name: str,
    overwrite_keys: list[str],
) -> None:

    """
    args:
        df: the DataFrame to write to DynamoDB
    returns: None
    Description:
        Writes the given DataFrame to DynamoDB using batch writes for efficiency.
    """

    LOGGER.info("Writing records to DynamoDB table %s", table_name)
    table = _resource().Table(table_name)

    with table.batch_writer(overwrite_by_pkeys=overwrite_keys) as batch:
        for row in df.toLocalIterator():
            batch.put_item(
                Item=_normalize_item(
                    row.asDict(recursive=True),
                    required_keys=set(overwrite_keys),
                )
            )

