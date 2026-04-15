"""Transformation helpers that standardize the processed Spark schema."""

from pyspark.sql import DataFrame, functions as F

from pipeline.preprocessing import build_source_map, preprocess_records


def transform_records(df: DataFrame) -> DataFrame:
    transformed_df = (
        df
        .withColumn("bookable_by_source", build_source_map("bookable"))
        .withColumn("country", F.initcap(F.trim(F.col("country"))))
        .withColumn("inventory_source", F.lower(F.trim(F.col("inventorySource"))))
        .withColumn("lastUpdated", F.to_timestamp(F.col("lastUpdated"), "MM-dd-yyyy HH:mm:ss"))
        .withColumn("star_rating", F.col("starRating").cast("double"))
        .withColumn("property_type_id", F.col("propertyType.id").cast("int"))
        .withColumn("property_type_name", F.trim(F.col("propertyType.name")))
        .withColumn("reference_price", F.col("referencePrice.value").cast("double"))
        .withColumn("reference_price_currency", F.upper(F.trim(F.col("referencePrice.currency"))))
        .withColumn("instant_book", F.col("vrboPropertyType.instantBook").cast("boolean"))
        .withColumn("brand_id", F.col("chainAndBrand.brandId").cast("int"))
        .withColumn("brand_name", F.trim(F.col("chainAndBrand.brandName")))
        .withColumn("chain_id", F.col("chainAndBrand.chainId").cast("int"))
        .withColumn("chain_name", F.trim(F.col("chainAndBrand.chainName")))
        .withColumn("is_bookable", F.element_at(F.col("bookable_by_source"), F.col("source")).cast("boolean"))
        .withColumn("processed_at", F.current_timestamp())
    )

    return transformed_df.select(
        "source",
        "property_id",
        "inventory_source",
        "country",
        "lastUpdated",
        "star_rating",
        "property_type_id",
        "property_type_name",
        "reference_price",
        "reference_price_currency",
        "instant_book",
        "is_bookable",
        "brand_id",
        "brand_name",
        "chain_id",
        "chain_name",
        "processed_at",
    )


def process_records(df: DataFrame) -> DataFrame:
    """
    args:
          df: the raw DataFrame read directly from JSONL input, with nested provider-specific ID structs
    returns: a DataFrame with cleaned and transformed fields ready for analytics and merging into Iceberg; 
         includes one row per property_id with a 'source' column indicating the provider for that property_id
   """
    normailized_df = preprocess_records(df)
    
    return transform_records(normailized_df)
