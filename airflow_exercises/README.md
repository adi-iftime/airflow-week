# ShopNova Orders — Airflow Lab

You are helping **ShopNova**, a small e-commerce company, automate how daily order files are processed.  
Today their ops team still copies CSVs by hand. By the end of this lab you will have a living Airflow pipeline — from Docker setup through branching, XCom, Bash, Params, TaskGroups, sensors, trigger rules, schedules, TaskFlow, and config (Variables / Params / Connections).

| | |
|---|---|
| **Time** | ~3–4 hours (skip later exercises if short on time) |
| **Airflow** | 2.11.2 via Docker Compose |
| **UI** | http://localhost:8081 (`admin` / `admin`) — port **8081** so dbt can keep **8080** |
| **Your file** | `dags/orders_pipeline.py` |
| **Source data** | `data/source/` (do not overwrite these files) |

Work through the exercises **in order**. Each one continues the same story and the same DAG.

---

## Exercise 0 — Open the shop (start Airflow)

ShopNova needs a place where pipelines can run. You will not install Airflow on your laptop Python — you will start a small Docker stack that already includes the web UI, scheduler, and a Postgres metadata database.

### What you need

- Docker Desktop (or Docker Engine + Compose v2)
- About 4 GB free for images

### Bring the platform up

From the `airflow_exercises` folder:

```bash
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env   # macOS / Linux — important for file permissions

docker compose up airflow-init
docker compose up -d
```

Then open [http://localhost:8081](http://localhost:8081) and log in with **admin** / **admin**.

Have a look around:

- The DAGs list (it may be empty for now — your pipeline appears after Exercise 1)
- The project folders on disk: `dags/` (your code), `data/source/` (synthetic orders)

`./dags` and `./data` are **mounted** into the containers. That means: edit files on your machine, and Airflow sees them — no image rebuild.

### A few words you will keep hearing

| Word | Meaning in this story |
|------|------------------------|
| **DAG** | The whole pipeline (Directed Acyclic Graph) |
| **Task** | One step in that pipeline |
| **Operator** | The template for a task (here: `PythonOperator`) |
| **Scheduler** | The component that decides when tasks run |
| **UI** | Where you trigger runs and read logs |

When you are done for the day:

```bash
docker compose down
```

**Done when:** the UI loads and you can log in as admin.

---

## Exercise 1 — First light on the warehouse floor

Before moving real orders, ShopNova wants a tiny signal: “the pipeline is alive.”  
You will teach `orders_pipeline` to print one friendly message and show up green in the UI.

Open `dags/orders_pipeline.py` and turn it into a minimal DAG like this:

```python
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator


def hello_orders() -> None:
    print("ShopNova orders pipeline ready")


with DAG(
    dag_id="orders_pipeline",
    description="ShopNova e-commerce orders file pipeline",
    start_date=datetime(2026, 7, 1),
    schedule=None,   # you trigger it by hand while learning
    catchup=False,
    tags=["shopnova", "lab"],
) as dag:
    hello = PythonOperator(
        task_id="hello_orders",
        python_callable=hello_orders,
    )
```

Save the file. Wait about 30 seconds for the scheduler to re-parse.

In the UI:

1. Unpause `orders_pipeline`
2. Click **Trigger DAG**
3. Open the run → task `hello_orders` → **Log**

You should see `ShopNova orders pipeline ready`.

**Tip:** If the DAG is missing, open **DAG Import Errors** in the UI — a typo usually hides there.

**Done when:** one green run, and the log contains your message.

---

## Exercise 2 — The daily orders arrive

Every morning ShopNova drops a CSV into a “source system.” Your job is to **copy → clean → summarize** it.

Look at the clean sample waiting for you:

`data/source/orders_day1.csv`

Columns: `order_id, customer_id, order_date, product, quantity, unit_price, status`  
Statuses: `placed`, `paid`, `cancelled`

Inside Docker, that folder is mounted at `/opt/airflow/data`. Extend your DAG with paths and three new functions.

### Paths (put near the top of the file)

```python
from pathlib import Path

DATA_DIR = Path("/opt/airflow/data")
SOURCE_DIR = DATA_DIR / "source"
INCOMING_DIR = DATA_DIR / "incoming"
PROCESSED_DIR = DATA_DIR / "processed"
REPORTS_DIR = DATA_DIR / "reports"

SOURCE_FILE = SOURCE_DIR / "orders_day1.csv"
INCOMING_FILE = INCOMING_DIR / "orders.csv"
```

Treat `source/` as read-only. Always copy into `incoming/` before processing.

### Extract — bring the file onto the workbench

```python
import shutil


def extract_orders() -> None:
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copy(SOURCE_FILE, INCOMING_FILE)
    print(f"Extracted → {INCOMING_FILE}")
```

### Transform — keep only usable rows

Drop rows where `order_id` is missing **or** `quantity <= 0`.

```python
import pandas as pd


def transform_orders() -> None:
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(INCOMING_FILE)
    clean = df[df["order_id"].notna() & (df["quantity"] > 0)].copy()
    out = PROCESSED_DIR / "orders_clean.csv"
    clean.to_csv(out, index=False)
    print(f"Clean rows: {len(clean)} → {out}")
```

### Load — write a tiny daily report

```python
def load_summary() -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(PROCESSED_DIR / "orders_clean.csv")
    df["revenue"] = df["quantity"] * df["unit_price"]
    status_counts = df["status"].value_counts()
    summary = pd.DataFrame(
        [
            {
                "row_count": len(df),
                "total_revenue": round(df["revenue"].sum(), 2),
                "placed": int(status_counts.get("placed", 0)),
                "paid": int(status_counts.get("paid", 0)),
                "cancelled": int(status_counts.get("cancelled", 0)),
            }
        ]
    )
    out = REPORTS_DIR / "daily_summary.csv"
    summary.to_csv(out, index=False)
    print(summary.to_string(index=False))
```

### Wire the story as a chain

Add operators for extract / transform / load, then connect them:

```python
extract = PythonOperator(task_id="extract_orders", python_callable=extract_orders)
transform = PythonOperator(task_id="transform_orders", python_callable=transform_orders)
load = PythonOperator(task_id="load_summary", python_callable=load_summary)

hello >> extract >> transform >> load
```

Trigger the DAG again. On your **host** machine you should now see:

- `data/incoming/orders.csv`
- `data/processed/orders_clean.csv`
- `data/reports/daily_summary.csv`

Day1 is clean: **18** rows in, **18** rows out.

**Done when:** the Graph view shows the chain, the three files exist, and the run is green.

---

## Exercise 3 — Two clerks at once (parallel tasks)

Extract is done. Before cleaning, ShopNova wants **two quick checks at the same time** — one counts rows, one validates columns. In Airflow, that is a fan-out: one task unlocks several downstream tasks together.

Add two small callables:

```python
def check_row_count() -> None:
    df = pd.read_csv(INCOMING_FILE)
    print(f"Row count: {len(df)}")
    if len(df) == 0:
        raise ValueError("Incoming file is empty")


def check_columns() -> None:
    df = pd.read_csv(INCOMING_FILE)
    required = {"order_id", "customer_id", "quantity", "unit_price", "status"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns: {missing}")
    print("Required columns present")
```

Create operators and **list** them on the right-hand side of `>>` (that means: run in parallel):

```python
check_rows = PythonOperator(
    task_id="check_row_count",
    python_callable=check_row_count,
)
check_cols = PythonOperator(
    task_id="check_columns",
    python_callable=check_columns,
)

hello >> extract >> [check_rows, check_cols] >> transform >> load
```

What this means:

- After `extract` succeeds, `check_row_count` and `check_columns` start **together**
- `transform` waits until **both** checks are green (fan-in)

Trigger the DAG and open the **Graph** view — the two check tasks should sit side by side.

**Done when:** both checks run in the same DAG run (overlapping or same slot) and the pipeline still finishes green.

---

## Exercise 4 — Bad weather in the data

Not every morning is clean. ShopNova also receives messy files — and flaky networks.  
You will add **retries**, then a **fork in the road**: good data continues to transform/load; dirty data goes to quarantine.

### Part A — Retries

Give tasks a second chance when something fails:

```python
from datetime import timedelta

default_args = {
    "owner": "shopnova-student",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="orders_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["shopnova", "lab"],
) as dag:
    ...
```

Then try this **optional experiment** inside `transform_orders` — add the `raise`, trigger once, watch retries in the UI, then delete that line:

```python
def transform_orders() -> None:
    # TEMPORARY — remove this line after you have watched the retries
    raise RuntimeError("boom")

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(INCOMING_FILE)
    clean = df[df["order_id"].notna() & (df["quantity"] > 0)].copy()
    out = PROCESSED_DIR / "orders_clean.csv"
    clean.to_csv(out, index=False)
    print(f"Clean rows: {len(clean)} → {out}")
```

In the UI you should see `transform_orders` fail and retry (up to 2 times, ~30 seconds apart) before it gives up. Remove `raise RuntimeError("boom")` when you are done so Part B can succeed.

### Part B — Branch on data quality

There is a dirty file ready for you: `data/source/orders_day2.csv`  
(empty `order_id` values and non-positive quantities).

Point the pipeline at it when you want to demo the bad path:

```python
SOURCE_FILE = SOURCE_DIR / "orders_day2.csv"   # switch back to orders_day1.csv for the happy path
QUARANTINE_DIR = DATA_DIR / "quarantine"
```

Add a branch decision. **Important:** `BranchPythonOperator` must return the exact `task_id` of the next step.

```python
from airflow.operators.python import BranchPythonOperator


def choose_path() -> str:
    df = pd.read_csv(INCOMING_FILE)
    if df["order_id"].isna().any():
        print("Null order_id detected → quarantine")
        return "quarantine_orders"
    print("Data looks usable → transform")
    return "transform_orders"


def quarantine_orders() -> None:
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    dest = QUARANTINE_DIR / INCOMING_FILE.name
    shutil.move(str(INCOMING_FILE), dest)
    print(f"Quarantined → {dest}")
```

Wire the fork (keep the parallel checks from Exercise 3):

```python
branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
quarantine = PythonOperator(task_id="quarantine_orders", python_callable=quarantine_orders)

hello >> extract >> [check_rows, check_cols] >> branch
branch >> transform >> load
branch >> quarantine
```

Story check:

1. With `orders_day2.csv` → run ends in **quarantine** (transform/load skipped)  
2. Switch back to `orders_day1.csv` → transform and load run again  

**Done when:** retries are configured, day2 hits quarantine, day1 still reaches the summary report.

---

## Exercise 5 — Pass a note along the belt (XCom)

Tasks can hand small values to each other with **XCom** (cross-communication).  
ShopNova wants `load_summary` to know how many clean rows `transform_orders` produced — without reading the CSV again.

Change `transform_orders` so it **returns** the row count (Airflow pushes a return value to XCom automatically):

```python
def transform_orders() -> int:
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(INCOMING_FILE)
    clean = df[df["order_id"].notna() & (df["quantity"] > 0)].copy()
    out = PROCESSED_DIR / "orders_clean.csv"
    clean.to_csv(out, index=False)
    print(f"Clean rows: {len(clean)} → {out}")
    return len(clean)   # ← pushed to XCom
```

Teach `load_summary` to pull that value. Classic operators receive `ti` (task instance) when you accept it as an argument:

```python
def load_summary(ti) -> None:
    row_count_from_xcom = ti.xcom_pull(task_ids="transform_orders")
    print(f"XCom says transform kept {row_count_from_xcom} rows")

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(PROCESSED_DIR / "orders_clean.csv")
    df["revenue"] = df["quantity"] * df["unit_price"]
    status_counts = df["status"].value_counts()
    summary = pd.DataFrame(
        [
            {
                "row_count": len(df),
                "row_count_xcom": row_count_from_xcom,
                "total_revenue": round(df["revenue"].sum(), 2),
                "placed": int(status_counts.get("placed", 0)),
                "paid": int(status_counts.get("paid", 0)),
                "cancelled": int(status_counts.get("cancelled", 0)),
            }
        ]
    )
    out = REPORTS_DIR / "daily_summary.csv"
    summary.to_csv(out, index=False)
    print(summary.to_string(index=False))
```

Trigger a **day1** run. In the UI: open `transform_orders` → **XCom** tab — you should see the returned integer.  
`load_summary` logs should mention the same number.

**Done when:** XCom shows the row count and `load_summary` prints it.

---

## Exercise 6 — A quick shell check (BashOperator)

Not every step needs Python. ShopNova’s ops lead likes a tiny shell heartbeat after a successful load — “did the report file land?”

Add a `BashOperator` that lists the reports folder:

```python
from airflow.operators.bash import BashOperator

list_reports = BashOperator(
    task_id="list_reports",
    bash_command="ls -la /opt/airflow/data/reports",
)
```

Hang it after load on the happy path only (checks stay in parallel before the branch):

```python
hello >> extract >> [check_rows, check_cols] >> branch
branch >> transform >> load >> list_reports
branch >> quarantine
```

Trigger day1. Open the `list_reports` log — you should see `daily_summary.csv` in the `ls` output.

**Done when:** `list_reports` is green and its log shows the report file.

---

## Exercise 7 — Choose the morning file in the UI (Params)

Stop editing `SOURCE_FILE` by hand. Airflow **Params** let you pick the source file when you click Trigger.

Add a param to the DAG and read it inside extract with Jinja templating (or via `context`):

```python
from airflow.models.param import Param


with DAG(
    dag_id="orders_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["shopnova", "lab"],
    params={
        "source_file": Param(
            "orders_day1.csv",
            type="string",
            enum=["orders_day1.csv", "orders_day2.csv"],
            description="Which synthetic file to process today",
        ),
    },
) as dag:
    ...
```

Update extract to use the param (templated fields work on many operators; for a Python callable, pull from context):

```python
def extract_orders(**context) -> None:
    filename = context["params"]["source_file"]
    src = SOURCE_DIR / filename
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copy(src, INCOMING_FILE)
    print(f"Extracted {filename} → {INCOMING_FILE}")
```

You can leave `SOURCE_FILE` unused now, or delete it.

In the UI: **Trigger DAG** → expand **Params** → choose `orders_day2.csv` → Trigger.  
You should land in quarantine. Trigger again with `orders_day1.csv` → transform / load / list_reports.

**Done when:** you can switch day1 / day2 from the Trigger form without editing Python.

---

## Exercise 8 — Label the graph (TaskGroup + docs)

As the graph grows, ShopNova wants clearer structure. Wrap the ETL steps in a **TaskGroup** and add a short **DAG doc** that appears in the UI.

```python
from airflow.utils.task_group import TaskGroup


with DAG(
    dag_id="orders_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["shopnova", "lab"],
    params={...},  # keep your params from Exercise 7
    doc_md="""
    ### ShopNova orders pipeline
    1. Extract a source CSV  
    2. Branch on data quality  
    3. Transform + load summary, or quarantine  
    """,
) as dag:
    hello = PythonOperator(task_id="hello_orders", python_callable=hello_orders)

    with TaskGroup("ingest") as ingest:
        extract = PythonOperator(task_id="extract_orders", python_callable=extract_orders)
        check_rows = PythonOperator(
            task_id="check_row_count",
            python_callable=check_row_count,
        )
        check_cols = PythonOperator(
            task_id="check_columns",
            python_callable=check_columns,
        )
        branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
        extract >> [check_rows, check_cols] >> branch

    with TaskGroup("happy_path") as happy_path:
        transform = PythonOperator(task_id="transform_orders", python_callable=transform_orders)
        load = PythonOperator(task_id="load_summary", python_callable=load_summary)
        list_reports = BashOperator(
            task_id="list_reports",
            bash_command="ls -la /opt/airflow/data/reports",
        )
        transform >> load >> list_reports

    quarantine = PythonOperator(
        task_id="quarantine_orders",
        python_callable=quarantine_orders,
    )

    hello >> ingest
    branch >> transform   # goes into happy_path
    branch >> quarantine
```

> Task ids inside a group look like `ingest.extract_orders`, `ingest.check_row_count`, and `happy_path.transform_orders`.  
> Update XCom and branch return values to match:
>
> ```python
> return "happy_path.transform_orders"   # or "quarantine_orders"
> # and
> ti.xcom_pull(task_ids="happy_path.transform_orders")
> ```

Open the Graph view — you should see grouped boxes and the DAG docs on the details panel.

**Done when:** TaskGroups render in the graph, branch/XCom still work with the new task ids, and `doc_md` is visible in the UI.

---

## Exercise 9 — Manual trigger vs the clock (schedules)

So far the DAG uses `schedule=None` — it only runs when **you** click Trigger. That is perfect for learning. In production, ShopNova also wants a morning automatic run.

### Manual (what you have now)

```python
with DAG(
    dag_id="orders_pipeline",
    start_date=datetime(2026, 7, 1),
    schedule=None,      # only UI / API / CLI triggers
    catchup=False,
    ...
) as dag:
    ...
```

### Scheduled

Try a daily schedule (then switch back to `None` if you prefer full control during the lab):

```python
with DAG(
    dag_id="orders_pipeline",
    start_date=datetime(2026, 7, 1),
    schedule="@daily",  # also valid: cron like "0 6 * * *"
    catchup=False,      # do NOT backfill every day since start_date
    ...
) as dag:
    ...
```

| | Manual (`schedule=None`) | Scheduled (`@daily`) |
|--|--------------------------|----------------------|
| Who starts the run? | You (Trigger button) | The scheduler |
| Good for | Labs, debugging, one-off loads | Recurring production jobs |
| `catchup` | Usually irrelevant | Keep `False` unless you want historical runs |

In the UI, open the DAG → **Details** and confirm the schedule field. Trigger once manually even with `@daily` set — manual runs still work.

**Done when:** you can explain the difference out loud and have tried both `None` and `@daily` (then leave whichever you prefer for the rest of the lab).

---

## Exercise 10 — Wait for the drop (Sensors)

Sometimes the file is not there yet. A **sensor** is a task that waits until a condition is true.

ShopNova will drop a flag file when the morning extract is ready to be picked up. Add a `FileSensor` **before** extract:

```python
from airflow.sensors.filesystem import FileSensor

wait_for_flag = FileSensor(
    task_id="wait_for_flag",
    filepath="/opt/airflow/data/incoming/ready.flag",
    fs_conn_id="fs_default",
    poke_interval=10,   # check every 10 seconds
    timeout=5 * 60,     # give up after 5 minutes
    mode="poke",
)
```

Wire it at the front of ingest:

```python
hello >> wait_for_flag >> extract >> [check_rows, check_cols] >> branch
```

On your **host**, create the flag when you want the DAG to continue:

```bash
mkdir -p data/incoming
touch data/incoming/ready.flag
```

Demo:

1. Delete `data/incoming/ready.flag` if it exists  
2. Trigger the DAG — `wait_for_flag` should stay yellow (up for retry / poking)  
3. In another terminal, `touch data/incoming/ready.flag`  
4. The sensor turns green and the rest of the pipeline runs  

> If `fs_default` is missing: Admin → Connections → add `fs_default` of type **File (path)** with Extra `{"path": "/"}`  
> (Many Airflow images already ship this connection.)

**Done when:** you have seen the sensor wait, then succeed after the flag appears.

---

## Exercise 11 — Always send a closing note (Trigger rules)

By default a task runs only if **all** upstream tasks succeeded (`all_success`).  
After a branch, one path is skipped — so a normal “notify” task at the end would **never** run.

**Trigger rules** change that. Add a closing task that runs when the branch finished somehow (happy path **or** quarantine):

```python
from airflow.utils.trigger_rule import TriggerRule


def notify_done(**context) -> None:
    print("ShopNova run finished (success or quarantine).")
    print(f"Run id: {context['run_id']}")


notify = PythonOperator(
    task_id="notify_done",
    python_callable=notify_done,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
)
```

Attach it after **both** endings:

```python
list_reports >> notify
quarantine >> notify
```

| Trigger rule | Meaning (simple) |
|--------------|------------------|
| `all_success` (default) | Every upstream succeeded |
| `all_done` | Every upstream finished (success, failed, or skipped) |
| `none_failed_min_one_success` | No failures; at least one success (skipped OK) |
| `one_success` | At least one upstream succeeded |

Trigger day1 and day2 once each — `notify_done` should run in **both** cases.

**Done when:** `notify_done` is green after a quarantine run (where `transform` was skipped).

---

## Exercise 12 — Less boilerplate (TaskFlow API)

Classic operators work, but Airflow also offers the **TaskFlow** style: decorate plain functions with `@task` and pass data as Python return values (XCom under the hood).

Add a small TaskFlow task that builds a short message from the XCom row count (or a fixed string). You can mix TaskFlow with classic operators.

```python
from airflow.decorators import task


@task(task_id="build_status_message")
def build_status_message(row_count: int) -> str:
    msg = f"ShopNova clean rows today: {row_count}"
    print(msg)
    return msg
```

Because `transform_orders` is still a classic operator that returns an int, pull XCom and feed TaskFlow like this:

```python
@task(task_id="fetch_row_count")
def fetch_row_count(ti=None) -> int:
    return ti.xcom_pull(task_ids="happy_path.transform_orders")


status = build_status_message(fetch_row_count())
load >> list_reports >> status >> notify
```

Or, cleaner long-term, rewrite one helper fully in TaskFlow:

```python
@task
def hello_orders_tf() -> None:
    print("ShopNova orders pipeline ready (TaskFlow)")
```

Use either `hello` classic **or** `hello_orders_tf()` at the start — no need for both.

**Done when:** a `@task` appears in the graph and its log prints your message.

---

## Exercise 13 — Variables vs Params vs Connections

ShopNova configures pipelines in three different places. They are easy to mix up — this exercise makes the difference concrete.

### Side-by-side

| | **Param** | **Variable** | **Connection** |
|--|-----------|--------------|----------------|
| Set where? | Trigger form / DAG `params={...}` | Admin → Variables (or env) | Admin → Connections |
| Lifetime | **This DAG run** | Shared across DAGs until changed | Shared credentials / endpoints |
| Good for | “Which file today?” | Feature flags, bucket names, thresholds | DB/API/host/login secrets |
| In code | `context["params"]["..."]` | `Variable.get("...")` | `BaseHook.get_connection("...")` or hooks |

You already use **Params** (Exercise 7). Now add a **Variable** and read a **Connection**.

### Variable

In the UI: Admin → Variables → **+**  

- Key: `shopnova_env`  
- Val: `lab`  

```python
from airflow.models import Variable


def hello_orders() -> None:
    env = Variable.get("shopnova_env", default_var="unknown")
    print(f"ShopNova orders pipeline ready (env={env})")
```

### Connection

You already need `fs_default` for the sensor. Inspect it in code:

```python
from airflow.hooks.base import BaseHook


def log_fs_connection() -> None:
    conn = BaseHook.get_connection("fs_default")
    print(f"Connection id={conn.conn_id} type={conn.conn_type}")
    print(f"Extra={conn.extra}")
```

```python
show_conn = PythonOperator(
    task_id="log_fs_connection",
    python_callable=log_fs_connection,
)

hello >> show_conn >> wait_for_flag
```

### Param (reminder)

```python
filename = context["params"]["source_file"]  # chosen at Trigger time
```

**Rule of thumb:** Params = *this run*, Variables = *shared config*, Connections = *how to reach a system*.

**Done when:** your hello log shows the Variable value, and `log_fs_connection` prints the connection metadata.

---

## If something breaks

| What you see | What to try |
|--------------|-------------|
| DAG missing | Check **Import Errors**; fix syntax |
| Code change not picked up | Wait ~30s, refresh the UI |
| Permission errors on `data/` | Ensure `.env` has `AIRFLOW_UID=$(id -u)`, then `docker compose down && docker compose up -d` |
| Port 8081 busy | Stop another Airflow stack, or change `8081:8080` in `docker-compose.yml` |
| `pandas` missing in a task | Recreate containers after compose changes: `docker compose up -d --force-recreate` |
| Branch behaves oddly | Return exact task ids (after Exercise 8: `happy_path.transform_orders` / `quarantine_orders`) |
| Parallel checks never start | Use a list: `extract >> [check_rows, check_cols] >> ...` |
| XCom empty | Confirm `transform_orders` **returns** a value and `load` uses the correct `task_ids` |
| Param ignored | Trigger via UI with Params expanded; `schedule=None` + Trigger form |
| Sensor stuck forever | `touch data/incoming/ready.flag` on the host; check `filepath` and `fs_default` |
| `notify_done` skipped | Set `trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS` and wire both branch ends into it |
| `Variable.get` KeyError | Create the Variable in the UI or pass `default_var=...` |
| Connection not found | Admin → Connections → add `fs_default` (File) |
