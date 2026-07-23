"""
shopnova_cosmos
===============

Same ShopNova ELT story as ``shopnova_pipeline``, but dbt is executed through
**Astronomer Cosmos** so every dbt model and dbt test appears as its own
Airflow task (Graph View shows the dbt lineage).

Classic DAG (unchanged)          This DAG
-------------------------        ---------------------------------
load → dbt run → dbt test        load → Cosmos DbtTaskGroup → report
       (2 Bash tasks)                   (1 task per model / test)

DuckDB allows only one writer at a time, so this DAG uses
``max_active_tasks=1`` to serialize Cosmos model builds safely.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)
from cosmos.constants import TestBehavior

from load_orders import load_orders, validate_raw_data
from report import generate_report

# ---------------------------------------------------------------------------
# Paths inside the Airflow containers (see docker-compose volume mounts)
# ---------------------------------------------------------------------------
DBT_PROJECT_PATH = Path("/opt/airflow/dbt")
DBT_PROFILES_YML = DBT_PROJECT_PATH / "profiles.yml"

# ---------------------------------------------------------------------------
# Cosmos configuration
# ---------------------------------------------------------------------------
# ProjectConfig — where the dbt project lives (models/, dbt_project.yml, …)
project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

# ProfileConfig — reuse the existing DuckDB profiles.yml (same warehouse file)
profile_config = ProfileConfig(
    profile_name="shopnova",
    target_name="dev",
    profiles_yml_filepath=DBT_PROFILES_YML,
)

# ExecutionConfig — use the dbt executable installed in the container image
execution_config = ExecutionConfig(
    dbt_executable_path="dbt",
)

# RenderConfig — emit a separate Airflow task for tests after each model
# so students can see generic tests next to the models they protect.
render_config = RenderConfig(
    test_behavior=TestBehavior.AFTER_EACH,
)

default_args = {
    "owner": "shopnova-demo",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="shopnova_cosmos",
    description=(
        "Same ELT pipeline as the classic demo, but using Astronomer Cosmos "
        "to visualize dbt lineage inside Airflow."
    ),
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    # Serialize tasks: DuckDB file warehouse allows a single writer
    max_active_tasks=1,
    tags=["shopnova", "duckdb", "dbt", "cosmos", "demo"],
    doc_md="""
    ### ShopNova + Cosmos

    1. **load_orders / validate_raw_data** — same Python landing into `bronze.orders_raw`
    2. **dbt_transform (Cosmos)** — one Airflow task per dbt model + tests
       (for example `stg_orders`, `dim_products`, `dim_customers`, `fct_daily_sales`)
    3. **generate_report** — same marts → console / `output/daily_sales.csv`

    Compare with **`shopnova_pipeline`**, which shells out to `dbt run` / `dbt test`
    as two opaque Bash tasks.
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

    # Cosmos expands this TaskGroup into the dbt DAG (models + tests)
    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={
            # deps already installed via container pip extras
            "install_deps": False,
            # forward SHOPNOVA_DUCKDB_PATH etc. into dbt subprocesses
            "append_env": True,
        },
    )

    report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    finish = EmptyOperator(task_id="finish")

    start >> load >> validate >> dbt_transform >> report >> finish
