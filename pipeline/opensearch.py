"""OpenSearch index management and Spark write helpers."""

import json
import urllib.error
import urllib.request

from pyspark.sql import DataFrame

from pipeline.config import (
    OPENSEARCH_HOST,
    OPENSEARCH_PORT,
)
from pipeline.utils import LOGGER


OPENSEARCH_MAPPING = {
    "properties": {
        "source": {"type": "keyword"},
        "property_id": {"type": "keyword"},
        "inventory_source": {"type": "keyword"},
        "country": {"type": "keyword"},
        "lastUpdated": {"type": "date"},
        "star_rating": {"type": "double"},
        "property_type_id": {"type": "integer"},
        "property_type_name": {
            "type": "text",
            "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
        },
        "reference_price": {"type": "double"},
        "reference_price_currency": {"type": "keyword"},
        "instant_book": {"type": "boolean"},
        "is_bookable": {"type": "boolean"},
        "brand_id": {"type": "integer"},
        "brand_name": {
            "type": "text",
            "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
        },
        "chain_id": {"type": "integer"},
        "chain_name": {
            "type": "text",
            "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
        },
        "processed_at": {"type": "date"},
    }
}

CHANGELOG_OPENSEARCH_MAPPING = {
    "properties": {
        "source": {"type": "keyword"},
        "property_id": {"type": "keyword"},
        "record_type": {"type": "keyword"},
        "changed_at": {"type": "date"},
        "new_record": {"type": "text"},
        "old_record": {"type": "text"},
    }
}

def _request(method: str, path: str, body: dict | None = None) -> tuple[int, str]:

    """
    args: 
         method: the HTTP method to use for the request (e.g. "GET", "PUT")
    return: 
        a tuple containing the HTTP status code and response body as a string
    """

    payload = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Content-Type": "application/json"}

    request = urllib.request.Request(
        url=f"http://{OPENSEARCH_HOST}:{OPENSEARCH_PORT}/{path.lstrip('/')}",
        data=payload,
        headers=headers,
        method=method,
    )

    try:
        with urllib.request.urlopen(request) as response:
            return response.status, response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8")


def ensure_index(index_name: str, mapping: dict[str, object]) -> None:

    """
    args: None
    returns: None
    Description:
        Checks if the OpenSearch index defined by OPENSEARCH_INDEX exists. If it does not
        exist, creates it with the mapping defined by OPENSEARCH_MAPPING. If it already exists,
        applies the mapping update to ensure it has the correct structure. Raises RuntimeError
        if any HTTP requests fail during this process.
    """

    status_code, _ = _request("HEAD", index_name)
    if status_code == 404:
        LOGGER.info("Creating OpenSearch index %s", index_name)
        create_body = {
            "settings": {
                "index": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                }
            },
            "mappings": mapping,
        }
        create_status, create_response = _request("PUT", index_name, create_body)
        if create_status not in (200, 201):
            raise RuntimeError(
                f"Failed to create OpenSearch index {index_name}: "
                f"HTTP {create_status} {create_response}"
            )
        return

    if status_code not in (200, 201):
        raise RuntimeError(f"Failed to check OpenSearch index {index_name}: HTTP {status_code}")

    LOGGER.info("OpenSearch index %s already exists; applying mapping update", index_name)
    mapping_status, mapping_response = _request(
        "PUT",
        f"{index_name}/_mapping",
        mapping,
    )
    if mapping_status not in (200, 201):
        raise RuntimeError(
            f"Failed to update mapping for OpenSearch index {index_name}: "
            f"HTTP {mapping_status} {mapping_response}"
        )


def write_to_opensearch(
    df: DataFrame,
    index_name: str,
    document_id_field: str,
    mode: str,
    operation: str,
) -> None:

    """
    args: 
        df: The DataFrame to write to OpenSearch
        mode: The write mode (e.g. "overwrite", "append")
        operation: The operation to perform (e.g. "index", "update")
    returns: None
    Description:
        Writes the given DataFrame to the OpenSearch index defined by OPENSEARCH_INDEX using the
        specified write mode(append) and operation. The DataFrame must contain a "property_id" column
        which is used as the document ID in OpenSearch. Raises RuntimeError if the write operation fails.
    """


    LOGGER.info(
        "Writing %s records to OpenSearch index %s using %s operation",
        mode,
        index_name,
        operation,
    )
    writer = (
        df.write.format("opensearch")
        .mode(mode)
        .option("opensearch.nodes", OPENSEARCH_HOST)
        .option("opensearch.port", OPENSEARCH_PORT)
        .option("opensearch.resource", index_name)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.mapping.id", document_id_field)
        .option("opensearch.write.operation", operation)
    )

    writer.save()

