# ShopNova — Airflow + DuckDB + dbt Demo

A working **ELT** example for a fictional e-commerce company (**ShopNova**). Morning order CSVs land in DuckDB, dbt cleans and models them, and Airflow orchestrates the whole run.

| | |
|---|---|
| **Stack** | Airflow 2.11 · DuckDB · dbt-duckdb · Astronomer Cosmos |
| **UI** | http://localhost:8082 (`admin` / `admin`) |
| **DAGs** | `shopnova_pipeline` (classic) · `shopnova_cosmos` (Cosmos) |
| **Data** | ~2000 orders (plus a few dirty rows on purpose) |

---

## Pipeline overview

```
                 CSV
                  │
                  ▼
             Airflow
                  │
                  ▼
        DuckDB (Bronze)
                  │
                  ▼
             dbt Models
         (Staging → Marts)
                  │
                  ▼
          Analytical Tables
                  │
                  ▼
         Airflow Reporting
```

| Tool | Role |
|------|------|
| **Airflow** | Orchestrates the pipeline (when steps run, retries, logs, UI) |
| **DuckDB** | Stores Bronze + analytical tables in one file warehouse |
| **dbt** | Owns SQL transforms and data-quality tests |

Business logic is **not** in Airflow Python. Loading and reporting are thin Python scripts; cleaning and aggregations live in **dbt SQL**.

**Mental model:**

- Airflow answers **when** and **in what order**
- DuckDB answers **where** the data lives
- dbt answers **how** the data should look

---

## What is Airflow?

Apache Airflow is a workflow orchestrator. You define a **DAG** (Directed Acyclic Graph) of tasks. Airflow schedules them, tracks success/failure, and stores logs.

In this project Airflow does **not** calculate revenue or filter bad rows. It only calls:

1. a Python loader  
2. `dbt run` / `dbt test` (or Cosmos, which expands those into many tasks)  
3. a Python reporter  

---

## What is DuckDB?

DuckDB is an embedded analytical database (think “SQLite for analytics”). One file — `warehouse/shopnova.duckdb` — holds:

- `bronze.orders_raw` — raw landing table (loaded by Python)
- `staging.stg_orders` — cleaned view (dbt)
- `marts.dim_*` / `marts.fct_*` — analytical tables (dbt)

No separate database server is required for the ShopNova warehouse.

---

## What is dbt?

**dbt** (data build tool) turns SQL `SELECT` statements into managed models (views/tables), with tests, docs, and lineage.

Here we use the **`dbt-duckdb`** adapter so dbt builds models **inside** the same DuckDB file Airflow loaded.

---

## Quick start

```bash
cd airflow_duckdb_dbt_demo
cp .env.example .env

# Recommended on macOS/Linux so mounted volumes are writable:
echo "AIRFLOW_UID=$(id -u)" >> .env

docker compose up
```

First boot pulls images and installs `duckdb`, `dbt-duckdb`, and `astronomer-cosmos` into the Airflow containers (a few minutes).

Then open **http://localhost:8082** → login **admin** / **admin** → trigger either:

- **`shopnova_pipeline`** — classic `dbt run` / `dbt test` Bash tasks  
- **`shopnova_cosmos`** — Cosmos expands each dbt model/test into its own Airflow task  

Stop:

```bash
docker compose down
```

---

## Project layout

```
airflow_duckdb_dbt_demo/
├── README.md
├── docker-compose.yml              # how the local Airflow platform is wired
├── .env.example                    # template for ports / admin user / AIRFLOW_UID
├── airflow/
│   ├── dags/
│   │   ├── shopnova_pipeline.py    # classic DAG (BashOperator for dbt)
│   │   └── shopnova_cosmos.py      # Cosmos DAG (one Airflow task per dbt model/test)
│   └── requirements.txt            # duckdb, dbt-duckdb, astronomer-cosmos
├── scripts/
│   ├── load_orders.py              # CSV → bronze.orders_raw
│   └── report.py                   # marts → console + output CSV
├── dbt/
│   ├── dbt_project.yml             # dbt project name + model config
│   ├── profiles.yml                # DuckDB connection (used inside Docker)
│   ├── models/sources.yml          # declares bronze.orders_raw as a source
│   ├── models/schema.yml           # column tests (unique, not_null, …)
│   ├── models/staging/stg_orders.sql
│   ├── models/marts/...
│   ├── macros/generate_schema_name.sql
│   └── tests/assert_positive_quantity.sql
├── data/sample_orders.csv          # ~2000 clean orders + a few dirty rows
├── warehouse/                      # shopnova.duckdb appears after load
└── output/                         # daily_sales.csv after report
```

---

## Understanding `docker-compose.yml`

Compose does **not** transform orders. It starts the processes Airflow needs and mounts your project folders into those containers so DAG code, scripts, dbt, CSV, and the DuckDB file are shared with the host.

### Services

| Service | What it is | Why it exists |
|---------|------------|---------------|
| `postgres` | Postgres database | Airflow’s **metadata** store (DAG runs, task state, users). This is **not** the ShopNova warehouse. |
| `airflow-init` | One-shot setup container | Migrates the metadata DB and creates the `admin` user on first boot. |
| `airflow-webserver` | Airflow UI | Serves http://localhost:8082 where you trigger DAGs and read logs. |
| `airflow-scheduler` | Airflow scheduler / worker | Parses DAGs and executes tasks (with `LocalExecutor` in this demo). |

### Volume mounts (host → container)

Editing files on your laptop is enough — Compose bind-mounts them; you do not rebuild the image for code changes.

| Host path | Container path | Meaning |
|-----------|----------------|---------|
| `./airflow/dags` | `/opt/airflow/dags` | DAG Python files Airflow discovers |
| `./scripts` | `/opt/airflow/scripts` | `load_orders.py` / `report.py` (`PYTHONPATH` points here) |
| `./dbt` | `/opt/airflow/dbt` | Full dbt project + `profiles.yml` |
| `./data` | `/opt/airflow/data` | Sample CSV and archive/incoming folders |
| `./warehouse` | `/opt/airflow/warehouse` | Shared DuckDB file (`shopnova.duckdb`) |
| `./output` | `/opt/airflow/output` | Report CSV written by the pipeline |
| `./logs` | `/opt/airflow/logs` | Airflow task/scheduler logs |

Because `warehouse/` is mounted, the same DuckDB file is visible both inside containers and on the host after a run.

### Important environment variables

| Variable | Meaning |
|----------|---------|
| `SHOPNOVA_DUCKDB_PATH` | Absolute path to the DuckDB warehouse **inside** the container |
| `SHOPNOVA_SAMPLE_CSV` / `SHOPNOVA_DATA_DIR` / `SHOPNOVA_OUTPUT_DIR` | Paths used by the load/report scripts |
| `DBT_PROFILES_DIR` | Where dbt looks for `profiles.yml` (`/opt/airflow/dbt`) |
| `PYTHONPATH` | Lets DAG files `import load_orders` / `import report` from `/opt/airflow/scripts` |
| `_PIP_ADDITIONAL_REQUIREMENTS` | Extra packages installed at container start: `duckdb`, `dbt-duckdb`, `astronomer-cosmos` |
| `AIRFLOW_WEBSERVER_HOST_PORT` | Host port for the UI (default **8082**) |

### Ports

| Port | Purpose |
|------|---------|
| **8082** | Airflow web UI |
| **8085** | Optional dbt docs (`dbt docs serve` from the scheduler) |

### `.env` / `.env.example`

Copy `.env.example` to `.env` before `docker compose up`. Typical contents:

- admin username/password for the UI  
- `AIRFLOW_WEBSERVER_HOST_PORT`  
- `AIRFLOW_UID` (so mounted folders are writable on macOS/Linux)

---

## Key project files (what they mean)

### Airflow

| File | Purpose |
|------|---------|
| `airflow/dags/shopnova_pipeline.py` | Classic DAG: defines the task graph and calls load → validate → `dbt run` → `dbt test` → report |
| `airflow/dags/shopnova_cosmos.py` | Same story, but dbt models/tests become individual Airflow tasks via Cosmos |
| `airflow/requirements.txt` | Documents the same extra packages Compose installs via `_PIP_ADDITIONAL_REQUIREMENTS` |

### Python scripts (I/O only)

| File | Purpose |
|------|---------|
| `scripts/load_orders.py` | Copies the sample CSV, creates `bronze.orders_raw` with DuckDB `read_csv_auto`, archives the file. Also defines `validate_raw_data` (table exists, required columns, row count > 0) — **not** business cleaning. |
| `scripts/report.py` | Reads mart tables, prints a sales summary, writes `output/daily_sales.csv` |

### dbt

| File | Purpose |
|------|---------|
| `dbt/dbt_project.yml` | Project name (`shopnova`), paths, and model defaults |
| `dbt/profiles.yml` | DuckDB connection; `path` uses `SHOPNOVA_DUCKDB_PATH` so Docker and local agree on the warehouse file |
| `dbt/models/sources.yml` | Declares `source('bronze', 'orders_raw')` — dbt reads what Airflow loaded; it does not ingest the CSV itself |
| `dbt/models/staging/stg_orders.sql` | Casts types, computes `revenue`, drops invalid rows/statuses |
| `dbt/models/marts/dim_*.sql` | Product and customer dimensions with lifetime metrics |
| `dbt/models/marts/fct_daily_sales.sql` | Daily grain fact: orders, revenue, quantity, average order value |
| `dbt/models/schema.yml` | Generic tests (`unique`, `not_null`, `accepted_values`, …) |
| `dbt/tests/assert_positive_quantity.sql` | Singular test: quantity must be > 0 |
| `dbt/macros/generate_schema_name.sql` | Keeps custom schemas (`staging`, `marts`) instead of prefixing them with the target name |

### Data and outputs

| Path | Purpose |
|------|---------|
| `data/sample_orders.csv` | Input dataset (~2000 rows + intentional dirty rows) |
| `data/incoming/` / `data/archive/` | Staging/archive locations used by the loader |
| `warehouse/shopnova.duckdb` | Created/updated when the load task runs (gitignored) |
| `output/daily_sales.csv` | Written by the report task |

---

## The Airflow DAGs

Two independent DAGs share the same CSV → DuckDB Bronze → dbt → report story.

### Classic DAG — `shopnova_pipeline`

```
start
  → load_orders
  → validate_raw_data
  → dbt_run          # BashOperator: `dbt run`
  → dbt_test         # BashOperator: `dbt test`
  → generate_report
  → finish
```

| Task | Operator | What it does |
|------|----------|--------------|
| `start` | EmptyOperator | Pipeline entry marker |
| `load_orders` | PythonOperator | CSV → `bronze.orders_raw` → archive |
| `validate_raw_data` | PythonOperator | Fail fast if Bronze is missing/empty/incomplete |
| `dbt_run` | BashOperator | Runs all models as **one** step |
| `dbt_test` | BashOperator | Runs all tests as **one** step |
| `generate_report` | PythonOperator | Queries marts → console + `output/daily_sales.csv` |
| `finish` | EmptyOperator | Pipeline exit marker |

In the Graph view you only see two dbt-related boxes. You know dbt ran; you do **not** see per-model progress inside Airflow.

### Cosmos DAG — `shopnova_cosmos`

```
start
  → load_orders
  → validate_raw_data
  → dbt_transform (Cosmos DbtTaskGroup)
        ├─ stg_orders (+ its tests)
        ├─ dim_products / dim_customers (+ tests)
        └─ fct_daily_sales (+ tests)
  → generate_report
  → finish
```

Same load + report Python. **Only the dbt execution mechanism changes:** Cosmos parses the dbt project and turns each model (and related tests, with `TestBehavior.AFTER_EACH`) into native Airflow tasks, so the Graph view shows dbt lineage.

`max_active_tasks=1` keeps DuckDB writes serialized (one writer at a time).

There is no separate `int_*` layer here — lineage is `stg_*` → `dim_*` / `fct_*`.

### Classic vs Cosmos

| | Classic (`shopnova_pipeline`) | Cosmos (`shopnova_cosmos`) |
|--|-------------------------------|----------------------------|
| dbt visibility in Airflow | Low (2 Bash tasks) | High (task per model/test) |
| Setup complexity | Lower | Higher (Cosmos configs) |
| Same dbt SQL? | Yes | Yes |
| Same DuckDB file? | Yes | Yes |

**When classic is enough:** thin orchestrator, dbt monitored elsewhere, small project.  
**When Cosmos helps:** retries/alerts/SLAs per model, clearer failure isolation, lineage visible in Airflow.

---

## Running a DAG and what changes

After `docker compose up`:

1. Open http://localhost:8082 and log in (`admin` / `admin`).
2. Open **`shopnova_pipeline`** (or **`shopnova_cosmos`**).
3. Unpause if needed, then **Trigger**.
4. Use the **Graph** view and task **Logs**.

| When this task runs… | Tool in play | Data change |
|----------------------|--------------|-------------|
| `load_orders` | DuckDB via Python | Creates/replaces `bronze.orders_raw` |
| `validate_raw_data` | DuckDB read | No rewrite; may fail the DAG |
| `dbt_run` / Cosmos models | dbt → DuckDB | Builds/replaces staging + marts |
| `dbt_test` / Cosmos tests | dbt | Pass/fail only |
| `generate_report` | DuckDB read + file write | Writes `output/daily_sales.csv` |

---

## DuckDB contents after a successful run

| Schema | Object | Produced by |
|--------|--------|-------------|
| `bronze` | `orders_raw` | `scripts/load_orders.py` |
| `staging` | `stg_orders` | dbt |
| `marts` | `dim_products` | dbt |
| `marts` | `dim_customers` | dbt |
| `marts` | `fct_daily_sales` | dbt |

File on disk: `warehouse/shopnova.duckdb` (gitignored; recreated if deleted).

Optional host check:

```bash
python -c "import duckdb; c=duckdb.connect('warehouse/shopnova.duckdb'); print(c.execute('SELECT COUNT(*) FROM bronze.orders_raw').fetchone()); print(c.execute('SELECT COUNT(*) FROM staging.stg_orders').fetchone())"
```

Expect Bronze count **>** staging count (dirty rows removed in `stg_orders`).

Use `SHOW ALL TABLES` when exploring — models live under `bronze` / `staging` / `marts`, not only `main`.

---

## dbt models (lineage)

```
bronze.orders_raw
        │
        ▼
    stg_orders          ← cast types, drop invalid rows, compute revenue
        │
        ├──────────────► dim_products
        │
        ├──────────────► dim_customers
        │
        └──────────────► fct_daily_sales
```

### `stg_orders`

- Casts ids, quantities, prices, dates  
- Lowercases status  
- Calculates `revenue = quantity * unit_price`  
- Removes null ids, `quantity <= 0`, and statuses outside `placed|paid|cancelled`  

The sample CSV includes a few dirty rows among ~**2000** clean orders so staging has something visible to filter.

### `dim_products`

One row per product + category, with lifetime order / quantity / revenue metrics.

### `dim_customers`

One row per `customer_id`, with lifetime metrics and first/last order dates.

### `fct_daily_sales`

Grain = `order_date`. Metrics: `total_orders`, `total_revenue`, `total_quantity_sold`, `average_order_value`.

---

## dbt tests

Defined in `dbt/models/schema.yml` and `dbt/tests/`:

- `order_id` **unique** + **not_null** on `stg_orders`  
- **accepted_values** for `status`  
- singular test **quantity > 0**  
- uniqueness on dimension/fact keys  

In the classic DAG, Airflow runs them via the `dbt_test` task. In Cosmos, tests appear next to their models.

---

## Report output

Task `generate_report` prints a summary like:

```
==================================================
ShopNova Daily Sales Report
==================================================

Orders processed : XXX
Revenue          : $XXXX
Products sold    : XXX
Average order    : $XX
Top Product      : XXXXX
Top Category     : XXXXX

==================================================
```

And writes **`output/daily_sales.csv`** (daily grain from `fct_daily_sales`).

---

## Useful commands

### Docker / Airflow

```bash
docker compose up
docker compose down
docker compose logs airflow-scheduler --tail 100
```

### dbt (inside the scheduler container)

```bash
docker compose exec airflow-scheduler bash -lc \
  'cd /opt/airflow/dbt && dbt run --project-dir . --profiles-dir .'

docker compose exec airflow-scheduler bash -lc \
  'cd /opt/airflow/dbt && dbt test --project-dir . --profiles-dir .'

docker compose exec airflow-scheduler bash -lc \
  'cd /opt/airflow/dbt && dbt docs generate --project-dir . --profiles-dir .'

docker compose exec airflow-scheduler bash -lc \
  'cd /opt/airflow/dbt && dbt docs serve --project-dir . --profiles-dir . --port 8085 --host 0.0.0.0'
```

Then open **http://localhost:8085** (Airflow stays on **8082**).

If the browser spins: stop any old `docs serve` (`Ctrl+C`), recreate the scheduler (`docker compose up -d --force-recreate airflow-scheduler`), generate docs again, then serve.

### Inspect DuckDB on the host

```bash
python -c "import duckdb; print(duckdb.connect('warehouse/shopnova.duckdb').execute('SHOW ALL TABLES').fetchall())"
```

---

## Design choices

- **BashOperator for dbt** on the classic DAG — easy to see the exact CLI.  
- **Cosmos DAG alongside** — same SQL, richer Graph view; `max_active_tasks=1` avoids DuckDB multi-writer conflicts.  
- **Python only for I/O** — load + report; transforms stay in dbt.  
- **Ports 8082 / 8085** — Airflow UI vs dbt docs.  
- **~2000 rows + dirty rows** — enough volume to look real; staging demonstrably filters bad data.  
