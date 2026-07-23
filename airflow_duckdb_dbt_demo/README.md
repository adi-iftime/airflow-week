# ShopNova — Airflow + DuckDB + dbt Demo

A **fully working ELT demonstration** for a Data Engineering Summer Practice live session (**45–60 minutes**).

This is **not** a student exercise sheet. It is a small production-style application you can run and walk through on stage.

| | |
|---|---|
| **Company** | ShopNova (fictional e-commerce) |
| **Stack** | Airflow 2.11 · DuckDB · dbt-duckdb · Astronomer Cosmos |
| **UI** | http://localhost:8082 (`admin` / `admin`) |
| **DAGs** | `shopnova_pipeline` (classic) · `shopnova_cosmos` (Cosmos) |
| **Data** | ~2000 orders (+ dirty rows for teaching) |
| **Talk length** | 45–60 minutes |

---

## What you will demonstrate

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

**Responsibilities (say this out loud):**

| Tool | Role in this demo |
|------|-------------------|
| **Airflow** | Orchestrates the pipeline (when steps run, retries, logs, UI) |
| **DuckDB** | Stores Bronze + analytical tables in one file warehouse |
| **dbt** | Owns SQL transforms and data-quality tests |

Business logic is **not** in Airflow Python. Loading and reporting are thin Python scripts; cleaning and aggregations live in **dbt SQL**.

---

## What is Airflow?

Apache Airflow is a workflow orchestrator. You define a **DAG** (Directed Acyclic Graph) of tasks. Airflow schedules them, tracks success/failure, and stores logs.

In this project Airflow does **not** calculate revenue or filter bad rows. It only calls:

1. a Python loader  
2. `dbt run` / `dbt test`  
3. a Python reporter  

---

## What is DuckDB?

DuckDB is an embedded analytical database (think “SQLite for analytics”). One file — `warehouse/shopnova.duckdb` — holds:

- `bronze.orders_raw` — raw landing table (loaded by Python)
- `staging.stg_orders` — cleaned view (dbt)
- `marts.dim_*` / `marts.fct_*` — analytical tables (dbt)

No separate database server is required for the warehouse.

---

## What is dbt?

**dbt** (data build tool) turns SQL `SELECT` statements into managed models (views/tables), with tests, docs, and lineage.

Here we use the **`dbt-duckdb`** adapter so dbt builds models **inside** the same DuckDB file Airflow loaded.

---

## Why they work well together

| Concern | Owner |
|---------|--------|
| Ordering, retries, visibility | Airflow |
| Cheap local analytical storage | DuckDB |
| Versioned SQL transforms + tests | dbt |

Airflow answers “**when** and **in what order**”.  
dbt answers “**how** the data should look”.  
DuckDB answers “**where** the data lives”.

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
├── docker-compose.yml
├── .env.example
├── airflow/
│   ├── dags/
│   │   ├── shopnova_pipeline.py    # classic: BashOperator dbt run/test
│   │   └── shopnova_cosmos.py      # Cosmos: one Airflow task per dbt model/test
│   └── requirements.txt            # duckdb, dbt-duckdb, astronomer-cosmos
├── scripts/
│   ├── load_orders.py              # CSV → bronze.orders_raw
│   └── report.py                   # marts → console + output CSV
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/sources.yml
│   ├── models/schema.yml           # schema tests
│   ├── models/staging/stg_orders.sql
│   ├── models/marts/...
│   ├── macros/generate_schema_name.sql
│   └── tests/assert_positive_quantity.sql
├── data/sample_orders.csv          # ~2000 clean orders + a few dirty rows
├── warehouse/                      # shopnova.duckdb appears after load
└── output/                         # daily_sales.csv after report
```

---

## The Airflow DAGs

This project ships **two independent DAGs** that share the same CSV → DuckDB Bronze → dbt models → report story.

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
| `load_orders` | PythonOperator | Copies CSV → loads `bronze.orders_raw` → archives file |
| `validate_raw_data` | PythonOperator | Fail-fast: table exists, columns present, row count > 0 |
| `dbt_run` | BashOperator | `dbt run` (staging + dims + fact) as **one** opaque step |
| `dbt_test` | BashOperator | `dbt test` as **one** opaque step |
| `generate_report` | PythonOperator | Queries marts, prints report, writes `output/daily_sales.csv` |
| `finish` | EmptyOperator | Pipeline exit marker |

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

Same load + report Python as the classic DAG. **Only the dbt execution mechanism changes:** Cosmos parses the existing dbt project and turns each model (and, with `TestBehavior.AFTER_EACH`, related tests) into native Airflow tasks so the Graph View shows dbt lineage.

> There is no separate `int_*` layer in this project’s SQL — lineage is `stg_*` → `dim_*` / `fct_*` (marts). Cosmos will display whatever models exist under `dbt/models/`.

Open the **Graph** view for each DAG during the talk and contrast the two shapes.

---

## Classic DAG vs Cosmos DAG (teaching)

### Classic DAG
Airflow calls:

- `dbt run`
- `dbt test`

via `BashOperator`. The UI shows **two** dbt-related boxes. You see that dbt ran; you do **not** see model-level progress, retries, or lineage inside Airflow.

**Common in industry when:**

- Teams want a thin orchestrator and already monitor dbt elsewhere (CI, dbt Cloud, docs).  
- The dbt project is small or treated as a single deployable unit.  
- Simplicity matters more than per-model observability in Airflow.

### Cosmos DAG
Airflow **imports the dbt graph** and displays **every model and test** as its own task. Dependencies between models become Airflow dependencies automatically.

**Common in industry when:**

- Data platform teams want Airflow to be the system of record for **retries, alerting, and SLAs per model**.  
- Large dbt projects need selective refreshes and clearer failure isolation.  
- Teaching / onboarding — the Graph View makes ELT lineage obvious.

| | Classic (`shopnova_pipeline`) | Cosmos (`shopnova_cosmos`) |
|--|-------------------------------|----------------------------|
| dbt visibility in Airflow | Low (2 Bash tasks) | High (task per model/test) |
| Setup complexity | Lower | Higher (Cosmos configs) |
| Same dbt SQL? | Yes | Yes (reused) |
| Same DuckDB file? | Yes | Yes |

---

## DuckDB contents

After a successful run:

| Schema | Object | Produced by |
|--------|--------|-------------|
| `bronze` | `orders_raw` | `scripts/load_orders.py` |
| `staging` | `stg_orders` | dbt |
| `marts` | `dim_products` | dbt |
| `marts` | `dim_customers` | dbt |
| `marts` | `fct_daily_sales` | dbt |

File on disk: `warehouse/shopnova.duckdb` (gitignored; recreated each demo if deleted).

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

The sample CSV intentionally includes a few dirty rows among ~**2000** clean orders so staging filters something visible during the demo.

### `dim_products`

One row per product + category, with lifetime order / quantity / revenue metrics.

### `dim_customers`

One row per `customer_id`, with lifetime metrics and first/last order dates.

### `fct_daily_sales`

Grain = `order_date`. Metrics:

- `total_orders`  
- `total_revenue`  
- `total_quantity_sold`  
- `average_order_value`  

---

## dbt tests

Defined in `dbt/models/schema.yml` and `dbt/tests/`:

- `order_id` **unique** + **not_null** on `stg_orders`  
- **accepted_values** for `status`  
- singular test **quantity > 0**  
- uniqueness on dimension/fact keys  

Airflow runs them via the `dbt_test` task.

---

## Report output

Task `generate_report` prints something like:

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

Then open **http://localhost:8085** on your computer  
(Airflow UI stays on **8082**; docs listen on **8085** inside the scheduler, mapped `8085:8085`).

If the browser still spins: stop any old `docs serve` (`Ctrl+C`), recreate the stack (`docker compose up -d --force-recreate airflow-scheduler`), generate docs again, then serve.

### Inspect DuckDB on the host (optional)

```bash
# Prefer SHOW ALL TABLES — models live in bronze/staging/marts, not main
python -c "import duckdb; print(duckdb.connect('warehouse/shopnova.duckdb').execute('SHOW ALL TABLES').fetchall())"
```

---

## Live presentation guide (45–60 min)

Use this as your speaking script. Goal: students leave knowing **where Airflow, DuckDB, and dbt appear in the files**, and **what changes at each pipeline step**.

### Agenda

| Block | Minutes | Focus |
|-------|---------|--------|
| 1. Story + big picture | 5 | Why ELT needs three tools |
| 2. `docker-compose.yml` | 7–8 | How the platform is wired |
| 3. Sample / dirty data | 5 | What arrives each morning |
| 4. Airflow DAG file | 7–8 | Orchestration only |
| 5. Live run | 8–10 | Graph + task logs |
| 6. Load + validate scripts | 6–7 | DuckDB Bronze (Python) |
| 7. dbt models + tests | 10–12 | SQL transforms & quality |
| 8. Report + wrap-up | 5–8 | Marts → insight; Q&A |

---

### Block 1 — Story + big picture (5 min)

**Say:**

> ShopNova receives a large morning orders CSV (~2000 rows). We want a trustworthy daily sales report — not a fragile notebook.

**Repeat the mantra:**

> Airflow = **when** · DuckDB = **where** · dbt = **how** (SQL)

Show the architecture diagram from earlier in this README.

**On the whiteboard / slide:**

| Step | Tool | What changes |
|------|------|----------------|
| Land CSV | Airflow + Python | File → `bronze.orders_raw` in DuckDB |
| Clean / model | dbt | Bronze → `staging` → `marts` tables |
| Test | dbt (via Airflow) | Fail the run if bad assumptions |
| Report | Airflow + Python | Read marts → console + `output/` |

---

### Block 2 — Walk `docker-compose.yml` (7–8 min)

Open **`docker-compose.yml`** in the IDE (fullscreen font).

**Point to and explain:**

1. **`postgres`** — Airflow’s own metadata DB (DAG runs, users). *Not* the ShopNova warehouse.  
2. **`airflow-webserver` / `airflow-scheduler`** — UI + brain that executes the DAG.  
3. **`airflow-init`** — first-time DB migrate + admin user.  
4. **Volume mounts** — this is how code/data reach the containers:

| Host path | Container path | Why it matters |
|-----------|----------------|----------------|
| `./airflow/dags` | `/opt/airflow/dags` | DAG code |
| `./scripts` | `/opt/airflow/scripts` | load / report Python |
| `./dbt` | `/opt/airflow/dbt` | dbt project |
| `./data` | `/opt/airflow/data` | CSV |
| `./warehouse` | `/opt/airflow/warehouse` | **DuckDB file** |
| `./output` | `/opt/airflow/output` | report CSV |

5. **Env vars** — `SHOPNOVA_DUCKDB_PATH`, `DBT_PROFILES_DIR`, `_PIP_ADDITIONAL_REQUIREMENTS` (`duckdb`, `dbt-duckdb`).  
6. **Ports** — Airflow UI **8082**; dbt docs **8085**.

**Teaching line:**

> Compose does not transform orders. It assembles the machines that run Airflow and give them access to the same DuckDB file and dbt project.

---

### Block 3 — Sample data (5 min)

Open **`data/sample_orders.csv`** (scroll: many rows).

**Say:**

- ~**2000** realistic orders across ~6 weeks and many customers/products.  
- A few **dirty rows** are planted (empty `order_id`, `quantity <= 0`, bad `status`, …).  
- Bronze will keep them; **staging will drop them** — that is intentional for teaching.

Optionally peek at one dirty row so students see the “before.”

---

### Block 4 — Walk the DAG file (7–8 min)

Open **`airflow/dags/shopnova_pipeline.py`**.

**Walk top to bottom:**

1. Imports: `EmptyOperator`, `PythonOperator`, `BashOperator` only.  
2. Imports from `load_orders` / `report` — thin orchestration.  
3. Task graph:

```text
start → load_orders → validate_raw_data → dbt_run → dbt_test → generate_report → finish
```

4. **`dbt_run` / `dbt_test`** are `BashOperator`s calling CLI — Airflow does not embed SQL.  
5. `schedule=None` — we trigger live for the demo.

**Ask the room:** “Where is revenue calculated?”  
**Answer:** Not here — in `stg_orders.sql`.

---

### Block 5 — Live run (8–10 min)

```bash
docker compose up
```

1. Open http://localhost:8082 → **`shopnova_pipeline`**.  
2. Show **Graph** (empty/previous state).  
3. **Trigger**.  
4. Narrate as boxes turn green — name the tool each time:

| When this task runs… | Tool in play | Data change |
|----------------------|--------------|-------------|
| `load_orders` | **DuckDB** via Python | Creates/replaces `bronze.orders_raw` |
| `validate_raw_data` | **DuckDB** read | No change; may fail the DAG |
| `dbt_run` | **dbt** → DuckDB | Builds/replaces staging + marts |
| `dbt_test` | **dbt** | No table rewrite; pass/fail |
| `generate_report` | **DuckDB** read + file write | Writes `output/daily_sales.csv` |

5. Open **`generate_report` → Log`** and read the sales report numbers (larger dataset → more impressive totals).

---

### Block 6 — Load + validate scripts (6–7 min)

Open **`scripts/load_orders.py`**.

**Highlight:**

- `CREATE SCHEMA bronze` / `CREATE OR REPLACE TABLE bronze.orders_raw`  
- `read_csv_auto` — landing raw types  
- Archive move to `data/archive/`  
- **`validate_raw_data`** — columns + non-empty only (not business rules)

**Say:**

> This is the only Python that writes business data. It stops at Bronze. Cleaning is dbt’s job.

Optional live check on the host after the run:

```bash
python -c "import duckdb; c=duckdb.connect('warehouse/shopnova.duckdb'); print(c.execute('SELECT COUNT(*) FROM bronze.orders_raw').fetchone()); print(c.execute('SELECT COUNT(*) FROM staging.stg_orders').fetchone())"
```

Expect Bronze count **>** staging count (dirty rows removed).

---

### Block 7 — dbt models + tests (10–12 min)

Open files in this order (leave each on screen ~1–2 min):

#### 1) `dbt/profiles.yml`
- Points dbt at the **same** DuckDB file Airflow uses (`SHOPNOVA_DUCKDB_PATH`).  
- **Tool:** dbt + DuckDB connection config.

#### 2) `dbt/models/sources.yml`
- Declares `source('bronze', 'orders_raw')`.  
- dbt does not load the CSV; it **reads** what Airflow loaded.

#### 3) `dbt/models/staging/stg_orders.sql`
- Casts types, builds `revenue`, filters invalid rows/statuses.  
- **Change:** dirty Bronze rows disappear from the analytical path.

#### 4) `dbt/models/marts/dim_products.sql` + `dim_customers.sql`
- Dimensions from staging (group by product/customer).  
- **Change:** reusable entity tables for metrics / future joins.

#### 5) `dbt/models/marts/fct_daily_sales.sql`
- Daily grain: orders, revenue, quantity, AOV; joins dims for lineage.  
- **Change:** report-ready fact table.

#### 6) `dbt/models/schema.yml` + `dbt/tests/assert_positive_quantity.sql`
- unique / not_null / accepted_values / quantity > 0.  
- Executed by Airflow task `dbt_test`.

**Say after the walk:**

> Airflow’s `dbt_run` is just “please execute these SQL files in dependency order.” The intelligence is in the models and tests.

Optional: start **dbt docs** on http://localhost:8085 and show lineage graph.

---

### Block 8 — Report script + close (5–8 min)

Open **`scripts/report.py`**.

- Reads **`marts.fct_daily_sales`** / **`marts.dim_products`** only.  
- Prints the banner report; writes **`output/daily_sales.csv`**.  
- No cleaning logic.

**Closing lines:**

1. Compose = platform  
2. DAG = order of operations  
3. DuckDB file = system of record for the demo warehouse  
4. dbt = transforms + tests  
5. Same pattern scales to Snowflake/BigQuery + managed Airflow  

Invite questions using the Q&A bullets below.

---

### Presenter cheat-sheet (print this)

| File | Tool(s) | What students should remember |
|------|---------|-------------------------------|
| `docker-compose.yml` | Docker / Airflow | Mounts + ports; Postgres ≠ DuckDB |
| `data/sample_orders.csv` | Source data | Large CSV + dirty rows |
| `airflow/dags/shopnova_pipeline.py` | Airflow | Orchestration graph only |
| `scripts/load_orders.py` | Airflow + DuckDB | Land Bronze |
| `scripts/report.py` | Airflow + DuckDB | Read marts |
| `dbt/profiles.yml` | dbt → DuckDB | Same warehouse path |
| `dbt/models/sources.yml` | dbt | Bronze as source |
| `stg_orders.sql` | dbt | Clean + revenue |
| `dim_*.sql` / `fct_*.sql` | dbt | Analytical model |
| `schema.yml` / `tests/` | dbt | Quality gates |

---

## Design choices (for Q&A)

- **BashOperator for dbt** — beginner-friendly; easy to show the exact CLI.  
- **Cosmos DAG alongside** — same SQL, richer Graph View; `max_active_tasks=1` avoids DuckDB multi-writer conflicts.  
- **No Cosmos / TaskFlow / sensors on the classic DAG** — keeps that graph readable on stage.  
- **Python only for I/O** — load + report.  
- **Port 8082 / 8085** — Airflow UI vs dbt docs.  
- **~2000 rows + dirty rows** — visible volume; staging filters something during the talk.  
- **`SHOW ALL TABLES`** — tables live in `bronze` / `staging` / `marts`, not `main`.  
