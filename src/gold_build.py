"""Gold build: order facts and daily aggregates using PySpark DataFrame API."""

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

from lib.delta import create_or_merge  # noqa: E402
from lib.pipeline_transforms import build_agg_sales_daily, build_fct_orders  # noqa: E402
from lib.spark import get_spark  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    catalog = args.catalog

    spark = get_spark("gold_build")
    orders = spark.table(f"{catalog}.silver.orders")
    order_items = spark.table(f"{catalog}.silver.order_items")
    payments = spark.table(f"{catalog}.silver.payments")

    fct = build_fct_orders(orders, order_items, payments)
    action = create_or_merge(
        spark,
        fct,
        f"{catalog}.gold.fct_orders",
        ["order_id"],
        update_condition="s._ingest_ts > t._ingest_ts",
    )
    print(f"{action} {catalog}.gold.fct_orders rows={spark.table(f'{catalog}.gold.fct_orders').count()}")

    fct_current = spark.table(f"{catalog}.gold.fct_orders")
    agg = build_agg_sales_daily(fct_current)
    action = create_or_merge(spark, agg, f"{catalog}.gold.agg_sales_daily", ["order_date"])
    print(f"{action} {catalog}.gold.agg_sales_daily rows={spark.table(f'{catalog}.gold.agg_sales_daily').count()}")


if __name__ == "__main__":
    main()
