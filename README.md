# Airflow Week

Materials for working with Apache Airflow and the DuckDB + dbt stack: guided Airflow exercises, a full ELT demo, and a from-scratch dbt project.

```
airflow-week/
├── README.md                         ← you are here
├── airflow_exercises/                ← Airflow fundamentals (guided exercises)
├── airflow_duckdb_dbt_demo/          ← end-to-end ELT demo (Airflow + DuckDB + dbt)
└── airflow_build_it_from_scratch/    ← build a dbt + DuckDB project from scratch
```

Start with **`airflow_exercises`** if you want to learn Airflow operators and patterns step by step. Use **`airflow_duckdb_dbt_demo`** when you want to see how Airflow orchestrates a real warehouse pipeline with DuckDB and dbt. Use **`airflow_build_it_from_scratch`** to learn dbt modeling on NYC taxi data (guide: `BUILD_FROM_SCRATCH.md`, project: `nyc_taxi/`).

Each folder has its own guide with setup steps, walkthroughs, and commands. This page only maps the repository.

---

## Ports and stacks

The two projects run **separate** Docker Compose stacks. Do not start both on the same machine without checking ports.

| Project | Airflow UI | Default login |
|---------|------------|---------------|
| `airflow_exercises` | http://localhost:8081 | `admin` / `admin` |
| `airflow_duckdb_dbt_demo` | http://localhost:8082 | `admin` / `admin` |

The demo also exposes dbt docs on **http://localhost:8085** when you serve them from the scheduler container.

---

## `airflow_exercises/` — Airflow fundamentals

Guided exercises that grow a single DAG (`orders_pipeline`) from a hello task into a full file-processing pipeline: extract/transform/load, parallel tasks, branching, retries, XCom, Bash, Params, TaskGroups, schedules, sensors, trigger rules, TaskFlow, and Variables / Connections.

| Path | Role |
|------|------|
| `README.md` | Exercise walkthrough (work through it in order) |
| `docker-compose.yml` | Airflow webserver, scheduler, Postgres metadata DB |
| `.env.example` | Copy to `.env` before `docker compose up` |
| `dags/orders_pipeline.py` | The DAG you edit for every exercise |
| `data/source/` | Sample CSVs (`orders_day1.csv`, `orders_day2.csv`) — treat as read-only |
| `data/incoming/` | Working copy of the file under process |
| `data/processed/` | Cleaned CSV after transform (created by the pipeline) |
| `data/reports/` | Daily summary CSV (created by the pipeline) |
| `data/quarantine/` | Bad files when the branch path fires (created by the pipeline) |

**Quick start**

```bash
cd airflow_exercises
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env   # macOS / Linux

docker compose up airflow-init
docker compose up -d
```

Then open http://localhost:8081 and follow `airflow_exercises/README.md`.

---

## `airflow_duckdb_dbt_demo/` — Airflow + DuckDB + dbt

A complete ShopNova ELT demo: morning CSV → Bronze in DuckDB → dbt staging/marts → sales report. Airflow orchestrates; DuckDB stores the warehouse; dbt owns SQL transforms and tests.

Two DAGs share the same data story:

- **`shopnova_pipeline`** — classic `BashOperator` for `dbt run` / `dbt test`
- **`shopnova_cosmos`** — Astronomer Cosmos expands each dbt model/test into its own Airflow task

| Path | Role |
|------|------|
| `README.md` | Architecture, DAG comparison, live walkthrough, useful commands |
| `docker-compose.yml` | Airflow stack + volume mounts for dags, scripts, dbt, data, warehouse, output |
| `.env.example` | Copy to `.env` before `docker compose up` |
| `airflow/dags/shopnova_pipeline.py` | Classic orchestration DAG |
| `airflow/dags/shopnova_cosmos.py` | Cosmos DAG (per-model Airflow tasks) |
| `airflow/requirements.txt` | Extra packages: `duckdb`, `dbt-duckdb`, `astronomer-cosmos` |
| `scripts/load_orders.py` | CSV → `bronze.orders_raw` |
| `scripts/report.py` | Marts → console report + `output/daily_sales.csv` |
| `dbt/` | dbt project (`profiles.yml`, models, schema tests, singular tests) |
| `dbt/models/staging/` | Cleaning / typing (`stg_orders`) |
| `dbt/models/marts/` | Dimensions and fact (`dim_*`, `fct_daily_sales`) |
| `data/sample_orders.csv` | ~2000 orders plus a few dirty rows for staging to filter |
| `data/incoming/` / `data/archive/` | Load landing and archive paths used by the loader |
| `warehouse/` | `shopnova.duckdb` appears after the first successful load |
| `output/` | `daily_sales.csv` after the report task |

**Quick start**

```bash
cd airflow_duckdb_dbt_demo
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env   # macOS / Linux

docker compose up
```

Then open http://localhost:8082, trigger `shopnova_pipeline` or `shopnova_cosmos`, and use `airflow_duckdb_dbt_demo/README.md` for the full walkthrough.

**Pipeline shape**

```
CSV → Airflow (load) → DuckDB bronze → dbt (staging → marts) → Airflow (report)
```

| Tool | Responsibility |
|------|----------------|
| Airflow | When steps run, retries, logs, UI |
| DuckDB | File-based warehouse (`warehouse/shopnova.duckdb`) |
| dbt | SQL transforms and data-quality tests |

---

## `airflow_build_it_from_scratch/` — dbt + DuckDB from scratch

Step-by-step guide (`BUILD_FROM_SCRATCH.md`) and a completed **`nyc_taxi`** project: NYC TLC green/yellow trips → staging → intermediate (union + zone enrichment) → `fct_trips` mart, with macros, `dbt_utils`, and custom tests.

| Path | Role |
|------|------|
| `BUILD_FROM_SCRATCH.md` | Phase-by-phase build guide |
| `nyc_taxi/` | Working dbt project |
| `nyc_taxi/data/` | Green/yellow trip parquet files |
| `nyc_taxi/seeds/taxi_zone_lookup.csv` | Zone reference seed |
| `nyc_taxi/models/` | staging / intermediate / marts |

**Quick start**

```bash
cd airflow_build_it_from_scratch
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install dbt-core dbt-duckdb
cd nyc_taxi
dbt deps && dbt build --exclude example
```

Profile `nyc_taxi` is expected in `~/.dbt/profiles.yml` (created by `dbt init`). Warehouse file: `nyc_taxi/dev.duckdb`.

---

## Suggested path

1. **`airflow_exercises`** — learn DAG structure, operators, and Airflow UI patterns.
2. **`airflow_build_it_from_scratch`** — learn dbt layering on DuckDB with real-ish taxi data.
3. **`airflow_duckdb_dbt_demo`** — see Airflow orchestrating DuckDB + dbt ELT end to end.

Keep the two Compose stacks separate: stop one (`docker compose down`) before starting the other if you only want one Airflow UI at a time.

