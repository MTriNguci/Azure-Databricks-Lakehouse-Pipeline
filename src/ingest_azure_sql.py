"""Ingest daily Azure SQL snapshots into bronze Delta tables through JDBC.

All DataFrame work uses PySpark DataFrame/functions API; no Spark SQL strings.
"""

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

from pyspark.sql import functions as F  # noqa: E402

from lib.contracts import check_header, load_contract  # noqa: E402
from lib.delta import write_partition_overwrite  # noqa: E402
from lib.secrets import get_secret  # noqa: E402
from lib.sources import SQL_SOURCES, bronze_table  # noqa: E402
from lib.spark import get_spark  # noqa: E402

SQLSERVER_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def read_jdbc_table(spark, jdbc_url: str, user: str, password: str, source: str):
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"src.{source}")
        .option("user", user)
        .option("password", password)
        .option("driver", SQLSERVER_DRIVER)
        .load()
    )


def resolve_snapshot_date(spark, jdbc_url: str, user: str, password: str, run_date: str) -> str:
    manifest = read_jdbc_table(spark, jdbc_url, user, password, "ingest_manifest")
    row = (
        manifest.withColumn("ingest_date", F.to_date("ingest_date"))
        .filter(F.col("ingest_date") <= F.to_date(F.lit(run_date)))
        .agg(F.max("ingest_date").alias("max_date"))
        .first()
    )
    if not row or row["max_date"] is None:
        raise SystemExit(f"no Azure SQL snapshot available on or before {run_date}")
    return row["max_date"].isoformat()


def ingest_one(spark, source: str, df, snapshot_date: str, catalog: str) -> None:
    contract = load_contract(source)
    report = check_header(contract, df.columns)
    print(report.summary())
    if report.is_breaking:
        raise SystemExit(f"breaking schema drift for {source}: {report.summary()}")

    columns = list(contract.column_names)
    bronze = df.filter(F.to_date(F.col("ingest_date")) == F.lit(snapshot_date)).select(
        *[F.col(column).cast("string").alias(column) for column in columns]
    )
    bronze = (
        bronze.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(f"azure-sql://src.{source}"))
        .withColumn("_record_hash", F.xxhash64(*[F.col(column) for column in columns]))
        .withColumn("_schema_version", F.lit(1))
        .withColumn("ingest_date", F.lit(snapshot_date))
    )
    target = bronze_table(catalog, source)
    write_partition_overwrite(bronze, target, "ingest_date")
    print(f"wrote {target} for snapshot {snapshot_date}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--run_date", default="")
    parser.add_argument("--snapshot_date", default="")
    parser.add_argument("--secret_scope", default="ecommerce")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    spark = get_spark("ingest_azure_sql")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    jdbc_url = get_secret(spark, args.secret_scope, "sql-jdbc-url")
    user = get_secret(spark, args.secret_scope, "sql-user")
    password = get_secret(spark, args.secret_scope, "sql-password")

    run_date = args.run_date or __import__("datetime").date.today().isoformat()
    snapshot_date = args.snapshot_date or resolve_snapshot_date(spark, jdbc_url, user, password, run_date)
    print(f"snapshot_date={snapshot_date} run_date={run_date}")

    for source in SQL_SOURCES:
        df = read_jdbc_table(spark, jdbc_url, user, password, source)
        ingest_one(spark, source, df, snapshot_date, args.catalog)


if __name__ == "__main__":
    main()
