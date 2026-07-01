"""
Extract layer: pulls raw source data into the Bronze layer with minimal
transformation, preserving the original records for lineage/auditability.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config


def get_spark_session(app_name: str = config.APP_NAME) -> SparkSession:
    """Build a SparkSession configured for Delta Lake.

    On Databricks / EMR this would instead use the pre-provisioned cluster
    session; this builder is for local development and CI test runs.
    """
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0",
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def extract_raw_sales(spark: SparkSession, source_path: str = config.RAW_DATA_PATH) -> DataFrame:
    """Read the raw CSV source and tag each record with ingestion metadata.

    Adding `_ingested_at` and `_source_file` columns here means every row in
    the Bronze layer can be traced back to exactly when and where it came
    from, which matters for audit/governance requirements in regulated
    environments (a pattern carried over from healthcare/finance pipelines).
    """
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(source_path)
    )

    df = df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.input_file_name()
    )

    return df


def write_bronze(df: DataFrame, target_path: str = config.BRONZE_PATH) -> None:
    """Persist raw records to the Bronze Delta table, appending new batches."""
    df.write.format("delta").mode("append").save(target_path)
