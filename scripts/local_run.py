"""Local end-to-end Delta run — no Azure required.

    python scripts/local_run.py --source fixtures
    python scripts/local_run.py --source raw
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F  # noqa: E402

from lib.contracts import check_header, load_contract  # noqa: E402
from lib.schemas import CSV_SOURCES, EVENTS  # noqa: E402
from lib.spark import get_spark  # noqa: E402
from lib.transforms import add_ingest_metadata, trim_strings  # noqa: E402

ROOTS = {
    "fixtures": {
        "orders": ["tests/fixtures/orders_sample.csv"],
        "order_items": ["tests/fixtures/order_items_sample.csv"],
        "customers": ["tests/fixtures/customers_sample.csv"],
        "products": ["tests/fixtures/products_sample.csv"],
        "payments": ["tests/fixtures/payments_sample.csv"],
    },
    "raw": {
        "orders": ["data/raw/olist_orders_dataset.csv"],
        "order_items": ["data/raw/olist_order_items_dataset.csv"],
        "customers": ["data/raw/olist_customers_dataset.csv"],
        "products": ["data/raw/olist_products_dataset.csv"],
        "payments": ["data/raw/olist_order_payments_dataset.csv"],
    },
}

EVENTS_FILE = {"fixtures": "tests/fixtures/events_sample.jsonl", "raw": ""}


def read_header(spark, path: str) -> list[str]:
    return spark.read.option("header", True).option("multiLine", True).csv(path).limit(0).columns


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=("fixtures", "raw"), default="fixtures")
    parser.add_argument("--out", default="data/staging/delta")
    parser.add_argument("--run-date", default=dt.date.today().isoformat())
    args = parser.parse_args()

    spark = get_spark("local-run")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    for table, paths in ROOTS[args.source].items():
        path = paths[0]
        if not Path(path).exists():
            print(f"skip {table}: {path} not found")
            continue

        contract = load_contract(table)
        report = check_header(contract, read_header(spark, path))
        print(report.summary())
        if report.is_breaking:
            raise SystemExit(f"breaking drift in {table}: {report.summary()}")

        schema, _ = CSV_SOURCES[table]
        df = spark.read.option("header", True).option("multiLine", True).schema(schema).csv(path)
        out = (
            trim_strings(df)
            .withColumn("ingest_date", F.lit(args.run_date))
        )
        out = add_ingest_metadata(out)
        out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            f"{args.out}/bronze/{table}_raw"
        )
        print(f"{table}: {out.count()} rows -> {args.out}/bronze/{table}_raw")

    events_file = EVENTS_FILE[args.source]
    if events_file and Path(events_file).exists():
        events = spark.read.schema(EVENTS).json(events_file).withColumn(
            "ingest_date", F.lit(args.run_date)
        )
        events.write.format("delta").mode("overwrite").save(f"{args.out}/bronze/events_raw")
        print(f"events: {events.count()} rows -> {args.out}/bronze/events_raw")

    spark.stop()


if __name__ == "__main__":
    main()
