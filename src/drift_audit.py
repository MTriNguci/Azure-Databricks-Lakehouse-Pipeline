"""Weekly drift audit: Unity Catalog table columns vs JSON contracts."""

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

from pyspark.sql import functions as F

from lib.contracts import load_contract
from lib.spark import get_spark

CONTRACT_TABLES = {
    "orders": "bronze.orders_raw",
    "order_items": "bronze.order_items_raw",
    "customers": "bronze.customers_raw",
    "products": "bronze.products_raw",
    "payments": "bronze.payments_raw",
    "events": "bronze.events_raw",
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    spark = get_spark("drift_audit")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.ops")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {args.catalog}.ops.schema_drift_events (
          detected_at TIMESTAMP, source STRING, checkpoint STRING, table_name STRING,
          change_type STRING, column_name STRING, policy STRING, contract_version INT,
          details STRING
        ) USING DELTA
        """
    )

    rows = []
    for name, table in CONTRACT_TABLES.items():
        contract = load_contract(name)
        actual = {
            r.column_name
            for r in spark.sql(
                f"SELECT column_name FROM {args.catalog}.information_schema.columns "
                f"WHERE table_schema = 'bronze' AND table_name = '{table.split('.')[1]}'"
            ).collect()
        }
        expected = set(contract.column_names)
        for col in sorted(expected - actual):
            rows.append((name, table, "drop", col, "stop"))
        for col in sorted(actual - expected):
            rows.append((name, table, "add", col, "auto_evolve"))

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
        )
        df.select(
            "detected_at", "source", "checkpoint", "table_name", "change_type",
            "column_name", "policy", "contract_version", "details",
        ).write.mode("append").saveAsTable(f"{args.catalog}.ops.schema_drift_events")

    print(f"drift audit complete: {len(rows)} events")


if __name__ == "__main__":
    main()
