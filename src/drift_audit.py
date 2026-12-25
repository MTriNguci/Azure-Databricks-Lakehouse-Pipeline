"""Drift audit: Unity Catalog bronze columns vs JSON contracts (PySpark DataFrame API)."""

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

from pyspark.sql import functions as F  # noqa: E402

from lib.contracts import load_contract  # noqa: E402
from lib.spark import get_spark  # noqa: E402

CONTRACT_TABLES = {
    "orders": "orders_raw",
    "order_items": "order_items_raw",
    "customers": "customers_raw",
    "products": "products_raw",
    "payments": "payments_raw",
    "events": "events_raw",
}

DRIFT_SCHEMA = (
    "detected_at timestamp, source string, checkpoint string, table_name string, "
    "change_type string, column_name string, policy string, contract_version int, details string"
)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--weekly_only", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    if args.weekly_only and not args.force and dt.datetime.now(dt.timezone.utc).weekday() != 6:
        print("drift audit skipped (not Sunday UTC; use --force to override)")
        return

    spark = get_spark("drift_audit")
    columns_view = spark.table(f"{args.catalog}.information_schema.columns")

    rows = []
    for name, table_name in CONTRACT_TABLES.items():
        contract = load_contract(name)
        actual = {
            row["column_name"]
            for row in columns_view.filter(
                (F.col("table_schema") == "bronze") & (F.col("table_name") == table_name)
            )
            .select("column_name")
            .collect()
        }
        expected = set(contract.column_names)
        for column in sorted(expected - actual):
            rows.append((name, f"bronze.{table_name}", "drop", column, "stop"))
        for column in sorted(actual - expected):
            rows.append((name, f"bronze.{table_name}", "add", column, "auto_evolve"))

    if rows:
        now = dt.datetime.now(dt.timezone.utc)
        df = spark.createDataFrame(
            rows,
            "source string, table_name string, change_type string, column_name string, policy string",
        )
        df = (
            df.withColumn("detected_at", F.lit(now))
            .withColumn("checkpoint", F.lit("audit"))
            .withColumn("contract_version", F.lit(1))
            .withColumn("details", F.lit("catalog vs contract"))
            .select(
                "detected_at",
                "source",
                "checkpoint",
                "table_name",
                "change_type",
                "column_name",
                "policy",
                "contract_version",
                "details",
            )
        )
        target = f"{args.catalog}.ops.schema_drift_events"
        if not spark.catalog.tableExists(target):
            spark.createDataFrame([], DRIFT_SCHEMA).write.format("delta").saveAsTable(target)
        df.write.mode("append").saveAsTable(target)
        print(f"drift audit complete: {len(rows)} events")
    else:
        print("drift audit complete: 0 events")


if __name__ == "__main__":
    main()
