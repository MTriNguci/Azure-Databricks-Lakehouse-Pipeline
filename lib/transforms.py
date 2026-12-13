"""Pure DataFrame transforms.

No AWS imports here: these functions are what the unit tests exercise and what the
Glue jobs call. Keep them deterministic and side-effect free.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def trim_strings(df: DataFrame) -> DataFrame:
    out = df
    for name, dtype in df.dtypes:
        if dtype == "string":
            out = out.withColumn(name, F.trim(F.col(name)))
    return out


def normalise_orders(df: DataFrame) -> DataFrame:
    """Trim text columns and lower-case the status enum."""
    out = trim_strings(df)
    if "order_status" in df.columns:
        out = out.withColumn("order_status", F.lower(F.col("order_status")))
    return out


def add_ingest_metadata(df: DataFrame, schema_version: int = 1) -> DataFrame:
    """Attach line-age/provenance columns used by every Bronze table."""
    source = [F.col(c) for c in df.columns]
    return (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_record_hash", F.xxhash64(*source))
        .withColumn("_schema_version", F.lit(schema_version))
    )


def dedupe_latest(
    df: DataFrame,
    key_columns: list[str],
    ts_column: str = "_ingest_ts",
) -> DataFrame:
    """Keep one row per natural key: newest ingest wins, hash breaks ties."""
    window = Window.partitionBy(*key_columns).orderBy(
        F.col(ts_column).desc(), F.col("_record_hash").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def select_contract_columns(df: DataFrame, column_names: tuple[str, ...]) -> DataFrame:
    """Project exactly the contract columns, in contract order."""
    return df.select([F.col(c) for c in column_names])
