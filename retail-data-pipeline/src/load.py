"""
Load layer: writes cleaned Silver records and aggregated Gold facts to
their Delta Lake destinations.
"""

from pyspark.sql import DataFrame

from src import config


def write_silver(df: DataFrame, target_path: str = config.SILVER_PATH) -> None:
    """Overwrite the Silver table with the latest cleaned snapshot.

    Using `overwrite` here keeps the example simple; a production pipeline
    would more likely use a MERGE (upsert) on transaction_id so historical
    Silver records aren't reprocessed unnecessarily on every run.
    """
    df.write.format("delta").mode("overwrite").save(target_path)


def write_gold(df: DataFrame, target_path: str) -> None:
    """Overwrite a Gold aggregate table with the latest computed metrics."""
    df.write.format("delta").mode("overwrite").save(target_path)
