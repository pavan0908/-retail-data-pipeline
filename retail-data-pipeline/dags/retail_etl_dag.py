"""
Airflow DAG for the retail sales ETL pipeline.

Orchestrates the Bronze -> Silver -> Gold flow as three independent tasks
so failures are isolated to a single layer and can be retried without
re-running the whole pipeline. In production this would submit each task
as a Databricks job run (DatabricksSubmitRunOperator) or an Azure Data
Factory pipeline trigger rather than a local PythonOperator/BashOperator;
the local version is kept here for portability and easy local testing.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["mukkamalapavan5@gmail.com"],
}

with DAG(
    dag_id="retail_sales_etl",
    description="Bronze -> Silver -> Gold ETL pipeline for retail sales transactions",
    default_args=default_args,
    schedule_interval="0 5 * * *",  # daily at 5am
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["retail", "etl", "delta-lake"],
) as dag:

    bronze_task = BashOperator(
        task_id="extract_to_bronze",
        bash_command="python -m src.pipeline --layer bronze",
    )

    silver_task = BashOperator(
        task_id="transform_to_silver",
        bash_command="python -m src.pipeline --layer silver",
    )

    gold_task = BashOperator(
        task_id="aggregate_to_gold",
        bash_command="python -m src.pipeline --layer gold",
    )

    bronze_task >> silver_task >> gold_task
