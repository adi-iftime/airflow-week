# Adding Airflow to the NYC Taxi dbt + DuckDB Project

You already have a working **dbt + DuckDB** project in
`duckdb_dbt_airflow_from_scratch/` (parquet sources → staging → intermediate →
`fct_trips`, plus seeds, macros, and tests).

This guide walks you through wrapping that project with **Apache Airflow** so
orchestration lives in a DAG:

1. **Load** green/yellow parquet files into DuckDB (`bronze` tables)
2. **Transform & test** with dbt (`dbt seed` / `dbt run` / `dbt test`)
3. **Orchestrate** those steps in Airflow
4. **Optional:** use **Astronomer Cosmos** so each dbt model/test appears as its
   own task in the Airflow Graph view

Work **inside** `duckdb_dbt_airflow_from_scratch/` for every command below.

```powershell
cd duckdb_dbt_airflow_from_scratch
```

---

## What you are building

```
data/*.parquet
        │
        ▼
   Airflow (load_trips)     ← Python + DuckDB
        │
        ▼
 bronze.green_tripdata
 bronze.yellow_tripdata
        │
        ▼
   Airflow (dbt seed/run/test)   ← dbt owns SQL + tests
        │
        ▼
 staging → intermediate → marts.fct_trips
```

| Tool | Responsibility |
|------|----------------|
| **Airflow** | When steps run, retries, logs, UI |
| **DuckDB** | File warehouse (`warehouse/nyc_taxi.duckdb`) |
| **dbt** | SQL transforms and data-quality tests |

Business cleaning stays in dbt. Airflow only loads Bronze and calls dbt.

---

## Phase 0 — Prerequisites and cleanup

You need:

- Docker Desktop (or Docker Engine + Compose v2)
- The completed dbt project in this folder (`models/`, `data/*.parquet`, etc.)

Optional but recommended: remove the scaffolded `models/example/` folder and its
block under `models:` in `dbt_project.yml`. That avoids the intentional
`not_null` failure on `my_first_dbt_model` during Airflow runs.

If you keep `example/`, always pass `--exclude example` to `dbt run` / `dbt test`
(shown in the DAG code below).

---

## Phase 1 — Why sources must change

Right now `_sources.yml` points dbt straight at parquet files:

```yaml
meta:
  external_location: "data/green_tripdata_2026-*.parquet"
```

That skips a real **load** step. For Airflow we want:

1. Python loads parquet → `bronze.*` tables in DuckDB
2. dbt reads those tables as sources (no `external_location`)

You will update sources in Phase 4, after the loader exists.

---

## Phase 2 — Project layout for Airflow

Create these folders/files next to your existing dbt project:

```
duckdb_dbt_airflow_from_scratch/
├── docker-compose.yml          ← new
├── .env.example                ← new
├── .env                        ← copy from .env.example (gitignored)
├── profiles.yml                ← new (used inside Docker)
├── airflow/
│   ├── dags/
│   │   └── nyc_taxi_pipeline.py
│   └── requirements.txt
├── scripts/
│   └── load_trips.py
├── warehouse/                  ← DuckDB file lands here
│   └── .gitkeep
├── data/                       ← already have parquet files
├── models/                     ← already have
├── macros/
├── seeds/
└── dbt_project.yml
```

```powershell
mkdir airflow
mkdir airflow\dags
mkdir scripts
mkdir warehouse
```

On macOS / Linux:

```bash
mkdir -p airflow/dags scripts warehouse
```

---

## Phase 3 — Environment and dependencies

### `.env.example`

```env
AIRFLOW_UID=50000

_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin

# Use 8083 so it does not clash with other Airflow stacks on 8081 / 8082
AIRFLOW_WEBSERVER_HOST_PORT=8083
```

### `.env`

```powershell
copy .env.example .env
```

On macOS / Linux, also set your user id so volume mounts are writable:

```bash
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env
```

### `airflow/requirements.txt`

```text
duckdb==1.2.1
dbt-duckdb==1.9.2
astronomer-cosmos==1.9.2
```

These packages are installed into the Airflow containers at startup via
`_PIP_ADDITIONAL_REQUIREMENTS` (see docker-compose).

---

## Phase 4 — Point dbt at a shared DuckDB warehouse

### Project-local `profiles.yml`

Create `profiles.yml` **in the project root** (next to `dbt_project.yml`). Airflow
will use this file via `--profiles-dir .` / `DBT_PROFILES_DIR`.

```yaml
duckdb_dbt_airflow_from_scratch:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "{{ env_var('NYC_TAXI_DUCKDB_PATH', 'warehouse/nyc_taxi.duckdb') }}"
      threads: 4
      schema: main
```

The profile name must match `profile:` in `dbt_project.yml`
(`duckdb_dbt_airflow_from_scratch`).

### Update `models/staging/_sources.yml`

Replace the parquet `external_location` entries with Bronze tables:

```yaml
sources:
  - name: nyc_taxi
    schema: bronze
    tables:
      - name: green_tripdata
      - name: yellow_tripdata
```

Staging SQL (`stg_green_tripdata.sql`, `stg_yellow_tripdata.sql`) can stay as-is:
they already use `{{ source('nyc_taxi', 'green_tripdata') }}` and
`{{ source('nyc_taxi', 'yellow_tripdata') }}`.

---

## Phase 5 — Load parquet into DuckDB (Python)

Create `scripts/load_trips.py`:

```python
"""
Load NYC TLC green/yellow parquet files into DuckDB Bronze tables.

Airflow only orchestrates this script — cleaning and aggregates stay in dbt.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb


def _paths() -> tuple[Path, Path]:
    duckdb_path = Path(
        os.environ.get(
            "NYC_TAXI_DUCKDB_PATH",
            "/opt/airflow/warehouse/nyc_taxi.duckdb",
        )
    )
    data_dir = Path(os.environ.get("NYC_TAXI_DATA_DIR", "/opt/airflow/data"))
    return duckdb_path, data_dir


def load_trips() -> str:
    """
    Create bronze.green_tripdata and bronze.yellow_tripdata from parquet globs.

    Returns:
        Absolute path to the DuckDB warehouse file.
    """
    duckdb_path, data_dir = _paths()
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    green_glob = str(data_dir / "green_tripdata_2026-*.parquet")
    yellow_glob = str(data_dir / "yellow_tripdata_2026-*.parquet")

    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze")

        con.execute(
            f"""
            CREATE OR REPLACE TABLE bronze.green_tripdata AS
            SELECT * FROM read_parquet('{green_glob}', union_by_name=True)
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE bronze.yellow_tripdata AS
            SELECT * FROM read_parquet('{yellow_glob}', union_by_name=True)
            """
        )

        green_n = con.execute(
            "SELECT COUNT(*) FROM bronze.green_tripdata"
        ).fetchone()[0]
        yellow_n = con.execute(
            "SELECT COUNT(*) FROM bronze.yellow_tripdata"
        ).fetchone()[0]
        print(f"Loaded bronze.green_tripdata → {green_n} rows")
        print(f"Loaded bronze.yellow_tripdata → {yellow_n} rows")
        print(f"Warehouse → {duckdb_path}")
    finally:
        con.close()

    return str(duckdb_path)


def validate_bronze() -> None:
    """Fail fast if Bronze is missing or empty before dbt runs."""
    duckdb_path, _ = _paths()
    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB file not found: {duckdb_path}")

    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        for table in ("green_tripdata", "yellow_tripdata"):
            exists = con.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'bronze' AND table_name = ?
                """,
                [table],
            ).fetchone()[0]
            if not exists:
                raise RuntimeError(f"Missing table bronze.{table}")

            n = con.execute(
                f"SELECT COUNT(*) FROM bronze.{table}"
            ).fetchone()[0]
            if n == 0:
                raise RuntimeError(f"bronze.{table} is empty")
            print(f"OK bronze.{table} → {n} rows")
    finally:
        con.close()
```

---

## Phase 6 — Docker Compose (Airflow platform)

Create `docker-compose.yml` in the project root:

```yaml
# NYC Taxi: Airflow + DuckDB + dbt
#
#   cp .env.example .env
#   # macOS/Linux: echo "AIRFLOW_UID=$(id -u)" >> .env
#   docker compose up
#
# UI: http://localhost:8083  (admin / admin)

x-airflow-common: &airflow-common
  image: apache/airflow:2.11.2
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__FERNET_KEY: ''
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'false'
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    AIRFLOW__API__AUTH_BACKENDS: 'airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session'
    AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: 'true'
    AIRFLOW__WEBSERVER__BASE_URL: http://localhost:${AIRFLOW_WEBSERVER_HOST_PORT:-8083}
    PYTHONPATH: /opt/airflow/scripts
    NYC_TAXI_DUCKDB_PATH: /opt/airflow/warehouse/nyc_taxi.duckdb
    NYC_TAXI_DATA_DIR: /opt/airflow/data
    DBT_PROFILES_DIR: /opt/airflow/dbt
    _PIP_ADDITIONAL_REQUIREMENTS: >-
      ${_PIP_ADDITIONAL_REQUIREMENTS:-duckdb==1.2.1 dbt-duckdb==1.9.2 astronomer-cosmos==1.9.2}
  volumes:
    - ./airflow/dags:/opt/airflow/dags
    - ./scripts:/opt/airflow/scripts
    - ./:/opt/airflow/dbt
    - ./data:/opt/airflow/data
    - ./warehouse:/opt/airflow/warehouse
    - ./logs:/opt/airflow/logs
  user: "${AIRFLOW_UID:-50000}:0"
  depends_on:
    postgres:
      condition: service_healthy

services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres-db-volume:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 10s
      retries: 5
      start_period: 5s
    restart: always

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        mkdir -p /sources/logs /sources/warehouse
        chown -R "${AIRFLOW_UID}:0" /sources/logs /sources/warehouse /sources/data || true
        exec /entrypoint airflow version
    environment:
      <<: *airflow-common-env
      _PIP_ADDITIONAL_REQUIREMENTS: ''
      _AIRFLOW_DB_MIGRATE: 'true'
      _AIRFLOW_WWW_USER_CREATE: 'true'
      _AIRFLOW_WWW_USER_USERNAME: ${_AIRFLOW_WWW_USER_USERNAME:-admin}
      _AIRFLOW_WWW_USER_PASSWORD: ${_AIRFLOW_WWW_USER_PASSWORD:-admin}
    user: "0:0"
    volumes:
      - ./:/sources

  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports:
      - "${AIRFLOW_WEBSERVER_HOST_PORT:-8083}:8080"
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: always
    depends_on:
      postgres:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8974/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: always
    depends_on:
      postgres:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

volumes:
  postgres-db-volume:
```

**What the mounts mean**

| Host path | Container path | Why |
|-----------|----------------|-----|
| `./airflow/dags` | `/opt/airflow/dags` | DAG code |
| `./scripts` | `/opt/airflow/scripts` | load / validate Python |
| `./` (project root) | `/opt/airflow/dbt` | full dbt project (`dbt_project.yml`, models, seeds, `profiles.yml`) |
| `./data` | `/opt/airflow/data` | parquet inputs |
| `./warehouse` | `/opt/airflow/warehouse` | shared DuckDB file |

Postgres here is **only** Airflow’s metadata DB (DAG runs, users). It is **not**
the taxi warehouse — that is DuckDB.

---

## Phase 7 — Classic Airflow DAG (`BashOperator` for dbt)

Create `airflow/dags/nyc_taxi_pipeline.py`:

```python
"""
NYC Taxi ELT — Airflow orchestrates; DuckDB stores; dbt transforms.

start → load_trips → validate_bronze → dbt_seed → dbt_run → dbt_test → finish
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from load_trips import load_trips, validate_bronze

DBT_DIR = "/opt/airflow/dbt"

default_args = {
    "owner": "nyc-taxi",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC TLC: parquet → DuckDB bronze → dbt staging/marts",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["nyc_taxi", "duckdb", "dbt"],
    doc_md="""
    ### NYC Taxi pipeline

    1. **load_trips** — parquet → `bronze.green_tripdata` / `bronze.yellow_tripdata`
    2. **validate_bronze** — fail fast if Bronze is empty
    3. **dbt_seed** — load `taxi_zone_lookup`
    4. **dbt_run** — staging → intermediate → marts
    5. **dbt_test** — schema + custom tests
    """,
) as dag:
    start = EmptyOperator(task_id="start")

    load = PythonOperator(
        task_id="load_trips",
        python_callable=load_trips,
    )

    validate = PythonOperator(
        task_id="validate_bronze",
        python_callable=validate_bronze,
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt seed --project-dir . --profiles-dir ."
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --project-dir . --profiles-dir . --exclude example"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --project-dir . --profiles-dir . --exclude example"
        ),
    )

    finish = EmptyOperator(task_id="finish")

    start >> load >> validate >> dbt_seed >> dbt_run >> dbt_test >> finish
```

In the classic DAG, dbt shows up as **two opaque boxes** (`dbt_run`, `dbt_test`).
You know dbt ran; you do **not** see each model as a separate Airflow task.

---

## Phase 8 — Bring the stack up and run the DAG

```powershell
docker compose up
```

First boot pulls images and installs `duckdb`, `dbt-duckdb`, and
`astronomer-cosmos` (a few minutes).

Then:

1. Open http://localhost:8083
2. Log in with **admin** / **admin**
3. Find **`nyc_taxi_pipeline`**, unpause it if needed
4. **Trigger** the DAG
5. Open **Graph** and watch tasks turn green
6. Open task **Logs** for `load_trips` and `dbt_run`

Stop when finished:

```powershell
docker compose down
```

### Sanity-check the warehouse on the host (optional)

```powershell
python -c "import duckdb; c=duckdb.connect('warehouse/nyc_taxi.duckdb'); print(c.execute('SHOW ALL TABLES').fetchall())"
```

You should see `bronze` tables plus dbt models (often under schemas such as
`main`, `staging`, or whatever your project configures).

---

## Phase 9 — Cosmos: show every dbt model in the Airflow Graph

With `BashOperator`, Airflow only sees `dbt run` / `dbt test`.
**Astronomer Cosmos** parses your dbt project and creates **one Airflow task per
dbt model (and optionally per test)**, so the Graph view mirrors dbt lineage.

Create `airflow/dags/nyc_taxi_cosmos.py`:

```python
"""
Same NYC Taxi ELT story as nyc_taxi_pipeline, but dbt runs through Cosmos.

Classic DAG                         This DAG
-------------------------------     ------------------------------------------
load → dbt_seed → dbt_run → test    load → dbt_seed → Cosmos DbtTaskGroup → …
       (opaque Bash tasks)                      (1 Airflow task per model/test)

DuckDB allows one writer at a time, so max_active_tasks=1 serializes builds.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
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

from load_trips import load_trips, validate_bronze

DBT_PROJECT_PATH = Path("/opt/airflow/dbt")
DBT_PROFILES_YML = DBT_PROJECT_PATH / "profiles.yml"

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

profile_config = ProfileConfig(
    profile_name="duckdb_dbt_airflow_from_scratch",
    target_name="dev",
    profiles_yml_filepath=DBT_PROFILES_YML,
)

execution_config = ExecutionConfig(
    dbt_executable_path="dbt",
)

# Emit a separate Airflow task for tests after each model
render_config = RenderConfig(
    test_behavior=TestBehavior.AFTER_EACH,
    exclude=["example"],
)

default_args = {
    "owner": "nyc-taxi",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="nyc_taxi_cosmos",
    description=(
        "Same ELT as nyc_taxi_pipeline, but Cosmos expands each dbt model/test "
        "into its own Airflow task."
    ),
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    tags=["nyc_taxi", "duckdb", "dbt", "cosmos"],
    doc_md="""
    ### NYC Taxi + Cosmos

    1. **load_trips / validate_bronze** — same Python Bronze landing
    2. **dbt_seed** — zone lookup seed
    3. **dbt_transform (Cosmos)** — one task per model/test
       (e.g. `stg_green_tripdata`, `int_trips_enriched`, `fct_trips`, …)
    """,
) as dag:
    start = EmptyOperator(task_id="start")

    load = PythonOperator(
        task_id="load_trips",
        python_callable=load_trips,
    )

    validate = PythonOperator(
        task_id="validate_bronze",
        python_callable=validate_bronze,
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=(
            f"cd {DBT_PROJECT_PATH} && "
            "dbt seed --project-dir . --profiles-dir ."
        ),
    )

    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={
            "install_deps": True,
            "append_env": True,
        },
    )

    finish = EmptyOperator(task_id="finish")

    start >> load >> validate >> dbt_seed >> dbt_transform >> finish
```

### Compare the two DAGs

| | Classic (`nyc_taxi_pipeline`) | Cosmos (`nyc_taxi_cosmos`) |
|--|-------------------------------|----------------------------|
| dbt visibility in Airflow | Low (Bash `run` / `test`) | High (task per model/test) |
| Setup | Simpler | Needs Cosmos configs |
| Same dbt SQL? | Yes | Yes |
| Same DuckDB file? | Yes | Yes |

Trigger **`nyc_taxi_cosmos`**, open **Graph**, and confirm you can see individual
models such as `stg_green_tripdata`, `int_trips_unioned`, `fct_trips`, and their
tests — instead of a single `dbt_run` box.

---

## Final layout checklist

```
duckdb_dbt_airflow_from_scratch/
├── README.md
├── docker-compose.yml
├── .env.example
├── .env
├── profiles.yml
├── dbt_project.yml
├── packages.yml
├── airflow/
│   ├── dags/
│   │   ├── nyc_taxi_pipeline.py
│   │   └── nyc_taxi_cosmos.py
│   └── requirements.txt
├── scripts/
│   └── load_trips.py
├── data/
│   ├── green_tripdata_2026-*.parquet
│   └── yellow_tripdata_2026-*.parquet
├── warehouse/                  # nyc_taxi.duckdb after first load
├── models/
│   ├── staging/
│   ├── intermediate/
│   └── marts/
├── macros/
└── seeds/
    └── taxi_zone_lookup.csv
```

---

## Troubleshooting

| Symptom | What to try |
|---------|-------------|
| DAG missing | **Admin → DAG Import Errors**; fix syntax / imports |
| `ModuleNotFoundError: load_trips` | Confirm `PYTHONPATH=/opt/airflow/scripts` and `scripts/load_trips.py` exists |
| dbt can't find profile | `profiles.yml` in project root; profile name matches `dbt_project.yml` |
| Empty Bronze / glob errors | Confirm parquet files exist under `data/` with the `2026-*` names |
| Permission errors on `warehouse/` / `logs/` | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose down && docker compose up` |
| Port 8083 busy | Change `AIRFLOW_WEBSERVER_HOST_PORT` in `.env` |
| Cosmos DAG import error | Wait for pip install of `astronomer-cosmos` on first container start; check scheduler logs |
| DuckDB lock / writer errors on Cosmos | Keep `max_active_tasks=1` on the Cosmos DAG |
| Example model test fails | Delete `models/example/` or keep `--exclude example` |

Useful logs:

```powershell
docker compose logs airflow-scheduler --tail 100
```

---

## Takeaways

1. **Airflow** decides *when* and *in what order*
2. **DuckDB** is *where* the data lives (one file under `warehouse/`)
3. **dbt** decides *how* data is cleaned, joined, aggregated, and tested
4. Classic Bash tasks are enough to orchestrate dbt; **Cosmos** is how you make
   dbt lineage visible inside the Airflow UI
