"""DataFrame/DeltaTable helpers used by the Databricks tasks (no Spark SQL strings)."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def write_partition_overwrite(df: DataFrame, table: str, partition_col: str) -> None:
    df.write.mode("overwrite").partitionBy(partition_col).format("delta").saveAsTable(table)


def create_or_merge(
    spark: SparkSession,
    df: DataFrame,
    target: str,
    keys: list[str],
    update_condition: str | None = None,
) -> str:
    """Create the target Delta table on first run, otherwise MERGE upsert on ``keys``."""
    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)
        return "created"

    on_clause = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    merge = (
        DeltaTable.forName(spark, target)
        .alias("t")
        .merge(df.alias("s"), on_clause)
    )
    if update_condition:
        merge = merge.whenMatchedUpdateAll(condition=update_condition)
    else:
        merge = merge.whenMatchedUpdateAll()
    merge.whenNotMatchedInsertAll().execute()
    return "merged"


def optimize_vacuum(spark: SparkSession, table: str, retain_hours: int = 168) -> None:
    delta_table = DeltaTable.forName(spark, table)
    delta_table.optimize().executeCompaction()
    delta_table.vacuum(retentionHours=retain_hours)
