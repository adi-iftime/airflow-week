"""
Load ShopNova order CSV into DuckDB Bronze layer.

Airflow only orchestrates this script — all SQL transforms live in dbt.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import duckdb


def _paths() -> tuple[Path, Path, Path, Path]:
    """Resolve warehouse / CSV / landing paths (Docker defaults, overridable via env)."""
    duckdb_path = Path(
        os.environ.get("SHOPNOVA_DUCKDB_PATH", "/opt/airflow/warehouse/shopnova.duckdb")
    )
    sample_csv = Path(
        os.environ.get("SHOPNOVA_SAMPLE_CSV", "/opt/airflow/data/sample_orders.csv")
    )
    data_root = Path(os.environ.get("SHOPNOVA_DATA_DIR", "/opt/airflow/data"))
    incoming_dir = data_root / "incoming"
    archive_dir = data_root / "archive"
    return duckdb_path, sample_csv, incoming_dir, archive_dir


def load_orders() -> str:
    """
    Copy the morning CSV into incoming/, load it as bronze.orders_raw, archive the file.

    Returns:
        Absolute path to the DuckDB warehouse file.
    """
    duckdb_path, sample_csv, incoming_dir, archive_dir = _paths()
    incoming_dir.mkdir(parents=True, exist_ok=True)
    archive_dir.mkdir(parents=True, exist_ok=True)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    if not sample_csv.exists():
        raise FileNotFoundError(f"Sample CSV not found: {sample_csv}")

    incoming_file = incoming_dir / "orders.csv"
    shutil.copy(sample_csv, incoming_file)
    print(f"Staged CSV → {incoming_file}")

    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
        # read_csv_auto keeps the demo simple; types are cleaned in dbt staging
        con.execute(
            """
            CREATE OR REPLACE TABLE bronze.orders_raw AS
            SELECT *
            FROM read_csv_auto(?, header=true, sample_size=-1)
            """,
            [str(incoming_file)],
        )
        row_count = con.execute("SELECT COUNT(*) FROM bronze.orders_raw").fetchone()[0]
        print(f"Loaded bronze.orders_raw → {row_count} rows into {duckdb_path}")
    finally:
        con.close()

    archived = archive_dir / "orders.csv"
    shutil.move(str(incoming_file), archived)
    print(f"Archived CSV → {archived}")
    return str(duckdb_path)


def validate_raw_data() -> None:
    """
    Lightweight raw checks before dbt runs.

    Business cleaning still belongs in dbt — this only fails the pipeline early
    if Bronze is empty or missing required columns.
    """
    duckdb_path, _, _, _ = _paths()
    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse missing: {duckdb_path}")

    required = {
        "order_id",
        "customer_id",
        "product",
        "category",
        "quantity",
        "unit_price",
        "status",
        "order_date",
    }

    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        exists = con.execute(
            """
            SELECT COUNT(*) FROM information_schema.tables
            WHERE lower(table_schema) = 'bronze'
              AND lower(table_name) = 'orders_raw'
            """
        ).fetchone()[0]
        if not exists:
            raise RuntimeError("bronze.orders_raw does not exist")

        cols = {
            str(r[0]).lower()
            for r in con.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE lower(table_schema) = 'bronze'
                  AND lower(table_name) = 'orders_raw'
                """
            ).fetchall()
        }
        missing = required - cols
        if missing:
            raise RuntimeError(f"bronze.orders_raw missing columns: {sorted(missing)}")

        row_count = con.execute("SELECT COUNT(*) FROM bronze.orders_raw").fetchone()[0]
        if row_count < 1:
            raise RuntimeError("bronze.orders_raw is empty")

        print(f"Raw validation OK — {row_count} rows, columns complete")
    finally:
        con.close()


if __name__ == "__main__":
    load_orders()
    validate_raw_data()
