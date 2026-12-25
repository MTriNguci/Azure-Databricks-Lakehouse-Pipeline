"""Delta upsert helper semantics — the property the pipeline depends on."""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lib.delta import create_or_merge  # noqa: E402


def test_create_or_merge_is_idempotent(spark) -> None:
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
    target = "silver.orders"
    spark.sql(f"DROP TABLE IF EXISTS {target}")

    source = spark.createDataFrame(
        [
            Row(order_id="o1", order_status="created", _ingest_ts="2026-01-01 00:00:00"),
            Row(order_id="o2", order_status="shipped", _ingest_ts="2026-01-01 00:00:00"),
        ]
    ).withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))

    assert create_or_merge(spark, source, target, ["order_id"]) == "created"

    update = spark.createDataFrame(
        [Row(order_id="o1", order_status="delivered", _ingest_ts="2026-01-02 00:00:00")]
    ).withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))

    assert (
        create_or_merge(
            spark, update, target, ["order_id"], "s._ingest_ts > t._ingest_ts"
        )
        == "merged"
    )
    assert (
        create_or_merge(
            spark, update, target, ["order_id"], "s._ingest_ts > t._ingest_ts"
        )
        == "merged"
    )

    result = spark.table(target)
    assert result.count() == 2
    assert result.filter("order_id = 'o1'").first()["order_status"] == "delivered"
