"""
Central configuration for the retail ETL pipeline.

In production this would be backed by environment variables / Azure Key Vault
secrets rather than hardcoded paths. Local paths are provided so the pipeline
can also be run end-to-end on a laptop for development and testing.
"""

import os

# --- Storage paths -----------------------------------------------------
# Locally these resolve to folders on disk. In Azure they map to ADLS Gen2
# container paths, e.g. abfss://raw@<storage_account>.dfs.core.windows.net/sales
RAW_DATA_PATH = os.environ.get("RAW_DATA_PATH", "data/raw/sales_transactions.csv")
BRONZE_PATH = os.environ.get("BRONZE_PATH", "data/lake/bronze/sales_transactions")
SILVER_PATH = os.environ.get("SILVER_PATH", "data/lake/silver/sales_transactions")
GOLD_SALES_BY_STORE_PATH = os.environ.get(
    "GOLD_SALES_BY_STORE_PATH", "data/lake/gold/fact_sales_by_store_day"
)
GOLD_SALES_BY_CATEGORY_PATH = os.environ.get(
    "GOLD_SALES_BY_CATEGORY_PATH", "data/lake/gold/fact_sales_by_category"
)

# --- Quality thresholds --------------------------------------------------
MIN_VALID_QUANTITY = 1
MIN_VALID_PRICE = 0.01

APP_NAME = "retail-sales-etl"
