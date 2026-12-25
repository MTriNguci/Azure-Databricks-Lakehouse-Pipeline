"""Weekly maintenance: OPTIMIZE + VACUUM for Silver/Gold tables via DeltaTable API."""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

try:
    _here = Path(__file__).resolve().parent
except NameError:  # Databricks executes the file through exec()
    import inspect

    _here = Path(inspect.currentframe().f_code.co_filename).resolve().parent
sys.path.insert(0, str(_here.parent))

from lib.delta import optimize_vacuum  # noqa: E402
from lib.spark import get_spark  # noqa: E402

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
    parser.add_argument("--weekly_only", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    if args.weekly_only and not args.force and dt.datetime.now(dt.timezone.utc).weekday() != 6:
        print("maintenance skipped (not Sunday UTC; use --force to override)")
        return

    spark = get_spark("maintenance")
    for table in TABLES:
        full = f"{args.catalog}.{table}"
        try:
            optimize_vacuum(spark, full, args.retain_hours)
            print(f"maintained {full}")
        except Exception as exc:  # noqa: BLE001 - one bad table must not stop the rest
            print(f"skipped {full}: {exc}")


if __name__ == "__main__":
    main()
