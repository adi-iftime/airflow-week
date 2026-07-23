"""
ShopNova ELT pipeline — Airflow orchestrates; DuckDB stores; dbt transforms.

Tasks
-----
start → load_orders → validate_raw_data → dbt_run → dbt_test → generate_report → finish
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from load_orders import load_orders, validate_raw_data
from report import generate_report

DBT_DIR = "/opt/airflow/dbt"

default_args = {
    "owner": "shopnova-demo",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="shopnova_pipeline",
    description="ShopNova ELT: CSV → DuckDB Bronze → dbt → sales report",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["shopnova", "duckdb", "dbt", "demo"],
    doc_md="""
    ### ShopNova pipeline

    1. **load_orders** — Python loads CSV into `bronze.orders_raw` (DuckDB)
    2. **validate_raw_data** — fail fast if Bronze is empty / incomplete
    3. **dbt_run** — build staging + marts in DuckDB
    4. **dbt_test** — data quality tests
    5. **generate_report** — read marts and print / export the daily report
    """,
) as dag:
    start = EmptyOperator(task_id="start")

    load = PythonOperator(
        task_id="load_orders",
        python_callable=load_orders,
    )

    validate = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --project-dir . --profiles-dir ."
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --project-dir . --profiles-dir ."
        ),
    )

    report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    finish = EmptyOperator(task_id="finish")

    start >> load >> validate >> dbt_run >> dbt_test >> report >> finish
