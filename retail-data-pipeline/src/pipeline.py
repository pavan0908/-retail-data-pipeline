"""
Pipeline entrypoint: runs the full Bronze -> Silver -> Gold flow.

Usage:
    python -m src.pipeline

This script is intentionally orchestration-agnostic — it can be triggered
locally for development, from the Airflow DAG in dags/retail_etl_dag.py, or
as a Databricks job task. The Airflow DAG simply shells out to this module
per layer so each stage can be retried / monitored independently.
"""

import logging
import sys

from src import config, extract, load, transform

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def run_bronze_layer(spark) -> None:
    logger.info("Extracting raw sales data from %s", config.RAW_DATA_PATH)
    raw_df = extract.extract_raw_sales(spark)
    record_count = raw_df.count()
    logger.info("Read %s raw records", record_count)
    extract.write_bronze(raw_df)
    logger.info("Bronze layer written to %s", config.BRONZE_PATH)


def run_silver_layer(spark) -> None:
    logger.info("Reading Bronze layer from %s", config.BRONZE_PATH)
    bronze_df = spark.read.format("delta").load(config.BRONZE_PATH)

    cleaned_df = transform.clean_sales(bronze_df)
    cleaned_count = cleaned_df.count()
    dropped = bronze_df.count() - cleaned_count
    logger.info(
        "Cleaned data: %s valid records, %s records dropped by quality rules",
        cleaned_count,
        dropped,
    )

    load.write_silver(cleaned_df)
    logger.info("Silver layer written to %s", config.SILVER_PATH)


def run_gold_layer(spark) -> None:
    logger.info("Reading Silver layer from %s", config.SILVER_PATH)
    silver_df = spark.read.format("delta").load(config.SILVER_PATH)

    sales_by_store_day = transform.build_fact_sales_by_store_day(silver_df)
    load.write_gold(sales_by_store_day, config.GOLD_SALES_BY_STORE_PATH)
    logger.info("Gold fact_sales_by_store_day written to %s", config.GOLD_SALES_BY_STORE_PATH)

    sales_by_category = transform.build_fact_sales_by_category(silver_df)
    load.write_gold(sales_by_category, config.GOLD_SALES_BY_CATEGORY_PATH)
    logger.info(
        "Gold fact_sales_by_category written to %s", config.GOLD_SALES_BY_CATEGORY_PATH
    )


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Run the retail ETL pipeline")
    parser.add_argument(
        "--layer",
        choices=["bronze", "silver", "gold", "all"],
        default="all",
        help="Which layer to run. Defaults to running all layers in sequence.",
    )
    args = parser.parse_args()

    spark = extract.get_spark_session()
    try:
        if args.layer in ("bronze", "all"):
            run_bronze_layer(spark)
        if args.layer in ("silver", "all"):
            run_silver_layer(spark)
        if args.layer in ("gold", "all"):
            run_gold_layer(spark)
        logger.info("Pipeline completed successfully")
    except Exception:
        logger.exception("Pipeline failed")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
