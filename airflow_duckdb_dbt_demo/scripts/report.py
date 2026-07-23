"""
Read ShopNova marts from DuckDB and print / export a daily sales report.

Called by Airflow after dbt has built analytical tables — no business SQL here.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb


def generate_report() -> str:
    """
    Query fct_daily_sales (+ dims) and write output/daily_sales.csv.

    Returns:
        Path to the exported CSV.
    """
    duckdb_path = Path(
        os.environ.get("SHOPNOVA_DUCKDB_PATH", "/opt/airflow/warehouse/shopnova.duckdb")
    )
    output_dir = Path(os.environ.get("SHOPNOVA_OUTPUT_DIR", "/opt/airflow/output"))
    output_dir.mkdir(parents=True, exist_ok=True)
    out_csv = output_dir / "daily_sales.csv"

    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse missing: {duckdb_path}")

    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        summary = con.execute(
            """
            SELECT
                COALESCE(SUM(total_orders), 0)::BIGINT AS orders_processed,
                COALESCE(SUM(total_revenue), 0)::DOUBLE AS revenue,
                COALESCE(SUM(total_quantity_sold), 0)::BIGINT AS products_sold,
                CASE
                    WHEN COALESCE(SUM(total_orders), 0) = 0 THEN 0
                    ELSE COALESCE(SUM(total_revenue), 0) / SUM(total_orders)
                END AS average_order
            FROM marts.fct_daily_sales
            """
        ).fetchone()

        top_product = con.execute(
            """
            SELECT product_name
            FROM marts.dim_products
            ORDER BY lifetime_revenue DESC NULLS LAST, product_name
            LIMIT 1
            """
        ).fetchone()

        top_category = con.execute(
            """
            SELECT category
            FROM marts.dim_products
            GROUP BY category
            ORDER BY SUM(lifetime_revenue) DESC NULLS LAST, category
            LIMIT 1
            """
        ).fetchone()

        # Full daily grain for the CSV export
        con.execute(
            f"""
            COPY (
                SELECT *
                FROM marts.fct_daily_sales
                ORDER BY order_date
            ) TO '{out_csv}' (HEADER, DELIMITER ',')
            """
        )
    finally:
        con.close()

    orders_processed, revenue, products_sold, average_order = summary
    top_product_name = top_product[0] if top_product else "n/a"
    top_category_name = top_category[0] if top_category else "n/a"

    report = f"""
==================================================
ShopNova Daily Sales Report
==================================================

Orders processed : {int(orders_processed)}
Revenue          : ${revenue:,.2f}
Products sold    : {int(products_sold)}
Average order    : ${average_order:,.2f}
Top Product      : {top_product_name}
Top Category     : {top_category_name}

==================================================
Exported: {out_csv}
==================================================
""".strip()

    print(report)
    return str(out_csv)


if __name__ == "__main__":
    generate_report()
