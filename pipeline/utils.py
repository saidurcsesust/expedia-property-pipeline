
import logging
from pipeline.config import ICEBERG_CATALOG, ICEBERG_TABLE_NAME
from pyspark.sql import DataFrame, SparkSession

logging.basicConfig(
    level="INFO",
    format="%(asctime)s %(levelname)s %(message)s",
)

LOGGER = logging.getLogger(__name__)

def read_jsonl(spark: SparkSession, path: str) -> DataFrame:
    LOGGER.info("Reading source data from %s", path)
    return (
        spark.read
        .option("multiline", "false")
        .option("mode", "PERMISSIVE")
        .json(path)
    )


def iceberg_table_name() -> str:
    return f"{ICEBERG_CATALOG}.{ICEBERG_TABLE_NAME}"
