"""Preprocessing helpers that expand nested provider IDs into row-level records."""

from pyspark.sql import DataFrame, functions as F

from pipeline.config import SOURCES


def build_source_map(struct_name: str) -> F.Column:
    """
    args:
        struct_name: the name of the nested struct column containing provider-specific fields, e.g.
                    "propertyId" with subfields for each provider source    
    returns:
        a Spark Column expression that builds a map of source name to the corresponding struct value, e.g.
            {"sourceA": propertyId.sourceA, "sourceB": propertyId.sourceB, ...}
    """
    entries: list[F.Column] = []
    for source in SOURCES:
        entries.extend((F.lit(source), F.col(f"{struct_name}.{source}")))
    return F.create_map(*entries)


def explode_property_ids(df: DataFrame) -> DataFrame:
    property_id_map = build_source_map("propertyId")

    return (
        df
        .withColumn("property_id_map", property_id_map)
        .select(
            "*",
            F.explode("property_id_map").alias("source", "property_id"),
        )
    )


def preprocess_records(df: DataFrame) -> DataFrame:
    """
     args:
        df: the raw DataFrame read directly from JSONL input, with nested provider-specific ID structs
    
    returns: 
        a DataFrame with one row per property_id, including a new 'source' 
            column that indicates the provider for that property_id
    """

    return (
        explode_property_ids(df)
        .withColumn("property_id", F.trim(F.col("property_id").cast("string")))
        .filter(F.col("property_id").isNotNull() & (F.col("property_id") != ""))
        .drop("propertyId", "property_id_map")
        .dropDuplicates(["property_id"])
    )
