"""Weekly maintenance: OPTIMIZE + VACUUM for Silver/Gold tables."""

from __future__ import annotations

import argparse

from lib.spark import get_spark

TABLES = [
    "silver.orders",
    "silver.customers",
    "silver.products",
    "silver.order_items",
    "silver.payments",
    "silver.events",
    "gold.fct_orders",
    "gold.agg_sales_daily",
]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--retain_hours", type=int, default=168)
    args = parser.parse_args(argv or [])

    spark = get_spark("maintenance")
    for table in TABLES:
        full = f"{args.catalog}.{table}"
        try:
            spark.sql(f"OPTIMIZE {full}")
            spark.sql(f"VACUUM {full} RETAIN {args.retain_hours} HOURS")
            print(f"maintained {full}")
        except Exception as exc:  # noqa: BLE001 - one bad table must not stop the rest
            print(f"skipped {full}: {exc}")
    spark.stop()


if __name__ == "__main__":
    main()
