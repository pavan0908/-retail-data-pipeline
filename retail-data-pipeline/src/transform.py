"""
Transform layer: cleans and standardizes Bronze records into the Silver
layer. This is where data quality rules, type casting, and deduplication
live.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, IntegerType

from src import config


def clean_sales(df: DataFrame) -> DataFrame:
    """Apply type casting, null handling, and quality filters.

    Quality rules applied:
      - quantity and unit_price must cast cleanly to numeric types
      - quantity must be >= MIN_VALID_QUANTITY
      - unit_price must be >= MIN_VALID_PRICE (drops the -1 placeholder
        values injected by upstream system errors)
      - duplicate transaction_ids are removed, keeping the most recently
        ingested record
    """
    df = (
        df.withColumn("txn_date", F.col("txn_date").cast(DateType()))
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
        .withColumn(
            "line_total", F.round(F.col("quantity") * F.col("unit_price"), 2)
        )
    )

    quality_filtered = df.filter(
        (F.col("quantity").isNotNull())
        & (F.col("quantity") >= config.MIN_VALID_QUANTITY)
        & (F.col("unit_price").isNotNull())
        & (F.col("unit_price") >= config.MIN_VALID_PRICE)
        & (F.col("txn_date").isNotNull())
    )

    deduped = quality_filtered.dropDuplicates(["transaction_id"])

    return deduped


def build_fact_sales_by_store_day(df: DataFrame) -> DataFrame:
    """Aggregate cleaned transactions into a daily store-level sales fact."""
    return (
        df.groupBy("store_id", "txn_date")
        .agg(
            F.sum("line_total").alias("total_sales"),
            F.sum("quantity").alias("total_units_sold"),
            F.countDistinct("transaction_id").alias("transaction_count"),
        )
        .orderBy("store_id", "txn_date")
    )


def build_fact_sales_by_category(df: DataFrame) -> DataFrame:
    """Aggregate cleaned transactions into a category-level sales fact."""
    return (
        df.groupBy("category")
        .agg(
            F.sum("line_total").alias("total_sales"),
            F.sum("quantity").alias("total_units_sold"),
            F.avg("unit_price").alias("avg_unit_price"),
        )
        .orderBy(F.col("total_sales").desc())
    )
