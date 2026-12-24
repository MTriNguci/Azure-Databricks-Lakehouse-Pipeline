"""Bronze ingest: raw files -> Delta tables (Databricks job task).

CSV sources are read in batch; the event stream is ingested with Auto Loader so
new files are picked up incrementally. Runs as a ``spark_python_task`` in the
Databricks bundle, so arguments arrive via ``sys.argv``.
"""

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

from lib.contracts import check_header, load_contract
from lib.schemas import CSV_SOURCES, EVENTS
from lib.spark import get_spark


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--raw_base", default="abfss://lake@<storage>.dfs.core.windows.net/raw")
    parser.add_argument("--checkpoint_base", default="abfss://lake@<storage>.dfs.core.windows.net/checkpoints")
    parser.add_argument("--run_date", default=dt.date.today().isoformat())
    parser.add_argument("--skip_csv", action="store_true")
    return parser.parse_args(argv)


def ingest_csv(spark, table: str, schema, filename: str, args: argparse.Namespace) -> None:
    uri = f"{args.raw_base}/olist/ingest_date={args.run_date}/{filename}"

    header_df = spark.read.option("header", True).option("multiLine", True).csv(uri).limit(0)
    report = check_header(load_contract(table), header_df.columns)
    print(report.summary())
    if report.is_breaking:
        raise SystemExit(f"breaking schema drift for {table}: {report.summary()}")

    df = (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(uri)
    )
    df = (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_record_hash", F.xxhash64(*[F.col(c) for c in schema.fieldNames()]))
        .withColumn("_schema_version", F.lit(1))
        .withColumn("ingest_date", F.lit(args.run_date))
    )

    (
        df.write.mode("overwrite")
        .partitionBy("ingest_date")
        .format("delta")
        .saveAsTable(f"{args.catalog}.bronze.{table}_raw")
    )
    print(f"wrote {args.catalog}.bronze.{table}_raw for {args.run_date}")


def ingest_events(spark, args: argparse.Namespace) -> None:
    uri = f"{args.raw_base}/events"
    checkpoint = f"{args.checkpoint_base}/bronze_events"

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{checkpoint}_schema")
        .schema(EVENTS)
        .load(uri)
    )
    query = (
        stream.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(f"{args.catalog}.bronze.events_raw")
    )
    query.awaitTermination()
    print(f"events ingested into {args.catalog}.bronze.events_raw")


def main(argv: list[str] | None = None) -> None:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    spark = get_spark("bronze_ingest")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    for table, (schema, filename) in CSV_SOURCES.items():
        if not args.skip_csv:
            ingest_csv(spark, table, schema, filename, args)

    ingest_events(spark, args)


if __name__ == "__main__":
    main()
