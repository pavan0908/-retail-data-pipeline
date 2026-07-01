# Retail Sales ETL Pipeline

A end-to-end batch ETL pipeline that ingests raw retail transaction data, cleans and validates it, and produces analytics-ready aggregate tables — built using the **Medallion (Bronze/Silver/Gold) architecture** on **Delta Lake**, orchestrated with **Airflow**, deployed to **Azure** via **Terraform**, and validated through a **GitHub Actions CI pipeline**.

This is a self-contained demo of the architecture pattern I use in production data engineering work: metadata-driven ingestion, PySpark-based transformation with enforced data quality rules, dimensional aggregate tables for BI consumption, and infrastructure-as-code for repeatable Azure deployments.

## Architecture

```
                ┌─────────────┐
   Raw CSV  --> │   Bronze    │  Raw ingestion, append-only, lineage metadata
  (source)      │ (Delta Lake)│
                └──────┬──────┘
                       │  clean, type-cast, dedupe, quality filters
                       ▼
                ┌─────────────┐
                │   Silver    │  Validated, conformed transaction records
                │ (Delta Lake)│
                └──────┬──────┘
                       │  aggregate
                       ▼
                ┌─────────────────────────────┐
                │   Gold                      │
                │  - fact_sales_by_store_day  │  --> Power BI / Tableau
                │  - fact_sales_by_category   │
                └─────────────────────────────┘
```

Orchestration: an **Airflow DAG** (`dags/retail_etl_dag.py`) runs each layer as an independent, retryable task on a daily schedule. Infrastructure for the Azure target environment (ADLS Gen2, Data Factory, Databricks workspace, Key Vault) is defined in `infra/` with Terraform. A GitHub Actions workflow lints and runs the PySpark unit test suite on every push.

## Tech Stack

| Layer | Tools |
|---|---|
| Processing | PySpark, Delta Lake |
| Orchestration | Apache Airflow |
| Storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Infrastructure | Terraform (Azure Data Factory, Databricks, Key Vault) |
| CI/CD | GitHub Actions |
| Testing | pytest |

## Project Structure

```
retail-data-pipeline/
├── data/raw/                  # sample source data
├── src/
│   ├── config.py              # paths & quality thresholds
│   ├── extract.py             # Bronze layer ingestion
│   ├── transform.py           # Silver cleaning + Gold aggregation logic
│   ├── load.py                # Delta Lake writers
│   └── pipeline.py            # CLI entrypoint, orchestrates all 3 layers
├── dags/
│   └── retail_etl_dag.py      # Airflow DAG definition
├── infra/                     # Terraform IaC for the Azure target environment
├── tests/
│   └── test_transform.py      # pytest unit tests for the transform logic
└── .github/workflows/ci-cd.yml
```

## Data Quality Rules Applied (Bronze → Silver)

- `quantity` and `unit_price` must cast cleanly to numeric types
- `quantity` must be a positive integer
- `unit_price` must be greater than zero (filters out invalid sentinel values like `-1` from upstream system errors)
- `transaction_id` deduplication, keeping the most recently ingested record
- Records failing any rule are dropped from Silver but remain in Bronze for audit/debugging

## Running Locally

```bash
# install dependencies
pip install -r requirements.txt -r requirements-dev.txt

# run the full pipeline (bronze -> silver -> gold)
python -m src.pipeline --layer all

# or run a single layer
python -m src.pipeline --layer silver

# run the test suite
pytest tests/ -v --cov=src
```

## Deploying the Azure Infrastructure

```bash
cd infra
terraform init -backend-config="resource_group_name=<rg>" \
                -backend-config="storage_account_name=<state-storage>" \
                -backend-config="container_name=tfstate" \
                -backend-config="key=retail-etl.tfstate"
terraform plan -var="environment=dev"
terraform apply -var="environment=dev"
```

This provisions:
- Resource group
- ADLS Gen2 storage account with `bronze`/`silver`/`gold` filesystems
- Azure Key Vault for pipeline secrets
- Azure Data Factory (orchestration/ingestion triggers)
- Azure Databricks workspace (runs the PySpark jobs)
- Role assignment granting Data Factory's managed identity write access to the lake

## Sample Output

Running the pipeline against the included sample dataset (500 synthetic retail transactions across 5 stores and 5 categories, with ~5% intentionally dirty records) produces:

- **Silver**: ~475 validated transaction records
- **Gold `fact_sales_by_store_day`**: daily total sales, units sold, and transaction count per store
- **Gold `fact_sales_by_category`**: total sales, units sold, and average unit price per category

These Gold tables are designed to be consumed directly by Power BI or Tableau for store performance and category trend dashboards.

## Notes

This is a portfolio/demo project built to mirror the architecture patterns used in production enterprise pipelines (healthcare and financial services data platforms), using synthetic retail data so it can be run and reviewed without any proprietary or sensitive information.
