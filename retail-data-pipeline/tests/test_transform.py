"""
Unit tests for src/transform.py using a local PySpark session.

Run with: pytest tests/ -v
"""

import pytest
from pyspark.sql import SparkSession

from src import transform


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("retail-etl-tests")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def raw_sales_df(spark):
    data = [
        ("TXN001", "2026-01-01", "ST-101", "Electronics", "3", "19.99"),
        ("TXN002", "2026-01-01", "ST-101", "Grocery", "5", "4.50"),
        ("TXN003", "2026-01-02", "ST-102", "Apparel", None, "29.99"),  # invalid: null qty
        ("TXN004", "2026-01-02", "ST-102", "Toys", "2", "-1"),  # invalid: negative price
        ("TXN001", "2026-01-01", "ST-101", "Electronics", "3", "19.99"),  # duplicate of TXN001
    ]
    columns = ["transaction_id", "txn_date", "store_id", "category", "quantity", "unit_price"]
    return spark.createDataFrame(data, columns)


def test_clean_sales_drops_invalid_quantity_and_price(raw_sales_df):
    cleaned = transform.clean_sales(raw_sales_df)
    result_ids = {row.transaction_id for row in cleaned.collect()}

    assert "TXN003" not in result_ids, "Records with null quantity should be dropped"
    assert "TXN004" not in result_ids, "Records with non-positive price should be dropped"


def test_clean_sales_deduplicates_transaction_id(raw_sales_df):
    cleaned = transform.clean_sales(raw_sales_df)
    txn001_count = cleaned.filter(cleaned.transaction_id == "TXN001").count()

    assert txn001_count == 1, "Duplicate transaction_ids should be deduplicated"


def test_clean_sales_computes_line_total(raw_sales_df):
    cleaned = transform.clean_sales(raw_sales_df)
    row = cleaned.filter(cleaned.transaction_id == "TXN002").collect()[0]

    assert row.line_total == pytest.approx(22.50)


def test_build_fact_sales_by_store_day(raw_sales_df):
    cleaned = transform.clean_sales(raw_sales_df)
    fact = transform.build_fact_sales_by_store_day(cleaned)
    row = fact.filter(fact.store_id == "ST-101").collect()[0]

    assert row.total_sales == pytest.approx(82.47)  # (3*19.99) + (5*4.50)
    assert row.transaction_count == 2


def test_build_fact_sales_by_category(raw_sales_df):
    cleaned = transform.clean_sales(raw_sales_df)
    fact = transform.build_fact_sales_by_category(cleaned)
    categories = {row.category for row in fact.collect()}

    assert categories == {"Electronics", "Grocery"}
