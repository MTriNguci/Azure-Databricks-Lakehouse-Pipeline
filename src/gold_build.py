"""Gold build: order facts and daily aggregates."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

try:
    _here = Path(__file__).resolve().parent
except NameError:  # Databricks executes the file through exec()
    import inspect

    _here = Path(inspect.currentframe().f_code.co_filename).resolve().parent
sys.path.insert(0, str(_here.parent))

from lib.spark import get_spark


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    c = args.catalog

    spark = get_spark("gold_build")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW fct_stage AS
        SELECT o.order_id, o.customer_id, o.order_date, o.order_status,
               o.delivery_days, o.is_late,
               count(i.order_item_id) AS items,
               cast(coalesce(sum(i.price), 0) AS decimal(14,2)) AS item_revenue,
               cast(coalesce(sum(i.freight_value), 0) AS decimal(14,2)) AS freight,
               cast(coalesce(max(p.payment_value), 0) AS decimal(14,2)) AS payment_total,
               max(o._ingest_ts) AS _ingest_ts
        FROM {c}.silver.orders o
        LEFT JOIN {c}.silver.order_items i ON o.order_id = i.order_id
        LEFT JOIN (
          SELECT order_id, sum(payment_value) AS payment_value
          FROM {c}.silver.payments GROUP BY order_id
        ) p ON o.order_id = p.order_id
        GROUP BY o.order_id, o.customer_id, o.order_date, o.order_status,
                 o.delivery_days, o.is_late
        """
    )
    if not spark.catalog.tableExists(f"{c}.gold.fct_orders"):
        spark.sql("SELECT * FROM fct_stage").write.format("delta").saveAsTable(
            f"{c}.gold.fct_orders"
        )
        print(f"created {c}.gold.fct_orders")
    else:
        spark.sql(
            f"""
            MERGE INTO {c}.gold.fct_orders t
            USING fct_stage s
            ON t.order_id = s.order_id
            WHEN MATCHED AND s._ingest_ts > t._ingest_ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        print(f"merged {c}.gold.fct_orders")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW agg_sales_daily_stage AS
        SELECT order_date, count(*) AS orders, sum(items) AS items,
               sum(item_revenue) AS revenue, sum(freight) AS freight
        FROM {c}.gold.fct_orders
        WHERE order_date IS NOT NULL
        GROUP BY order_date
        """
    )
    if not spark.catalog.tableExists(f"{c}.gold.agg_sales_daily"):
        spark.sql("SELECT * FROM agg_sales_daily_stage").write.format("delta").saveAsTable(
            f"{c}.gold.agg_sales_daily"
        )
        print(f"created {c}.gold.agg_sales_daily")
    else:
        spark.sql(
            f"""
            MERGE INTO {c}.gold.agg_sales_daily t
            USING agg_sales_daily_stage s
            ON t.order_date = s.order_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        print(f"merged {c}.gold.agg_sales_daily")

    print(f"wrote {c}.gold.fct_orders and {c}.gold.agg_sales_daily")


if __name__ == "__main__":
    main()
