from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lib.pipeline_transforms import (  # noqa: E402
    build_agg_sales_daily,
    build_fct_orders,
    dedupe_latest,
    ensure_ingest_metadata,
    stage_orders,
)


def test_stage_orders_casts_and_computes(spark):
    src = spark.createDataFrame(
        [
            Row(
                order_id="o1",
                customer_id="c1",
                order_status=" DELIVERED ",
                order_purchase_timestamp="2026-01-01 00:00:00",
                order_approved_at="2026-01-01 01:00:00",
                order_delivered_customer_date="2026-01-03 00:00:00",
                order_estimated_delivery_date="2026-01-02 00:00:00",
                _ingest_ts="2026-01-04 00:00:00",
                _schema_version=1,
            )
        ]
    ).withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))

    out = stage_orders(src).first()
    assert out["order_status"] == "delivered"
    assert out["delivery_days"] == 2
    assert out["is_late"] is True


def test_ensure_ingest_metadata_reads_load_ts(spark):
    src = spark.createDataFrame(
        [Row(order_id="o1", load_ts="2026-01-01 00:00:00")]
    ).withColumn("load_ts", F.to_timestamp("load_ts"))
    out = ensure_ingest_metadata(src)
    row = out.first()
    assert row["_ingest_ts"] == row["load_ts"]
    assert row["_schema_version"] == 1


def test_dedupe_keeps_newest(spark):
    src = spark.createDataFrame(
        [
            Row(order_id="o1", status="created", ts="2026-01-01 00:00:00"),
            Row(order_id="o1", status="delivered", ts="2026-01-02 00:00:00"),
        ]
    ).withColumn("_ingest_ts", F.to_timestamp("ts"))
    out = dedupe_latest(src, ["order_id"])
    assert out.count() == 1
    assert out.first()["status"] == "delivered"


def test_build_fct_orders_and_daily_agg(spark):
    orders = spark.createDataFrame(
        [
            Row(
                order_id="o1",
                customer_id="c1",
                order_date="2026-01-01",
                order_status="delivered",
                delivery_days=2,
                is_late=False,
                _ingest_ts="2026-01-04 00:00:00",
            )
        ]
    ).withColumn("order_date", F.to_date("order_date")).withColumn(
        "_ingest_ts", F.to_timestamp("_ingest_ts")
    )
    items = spark.createDataFrame(
        [Row(order_id="o1", order_item_id=1, price="10.00", freight_value="2.00")]
    ).withColumn("price", F.col("price").cast("decimal(12,2)")).withColumn(
        "freight_value", F.col("freight_value").cast("decimal(12,2)")
    )
    payments = spark.createDataFrame([Row(order_id="o1", payment_value="12.00")]).withColumn(
        "payment_value", F.col("payment_value").cast("decimal(12,2)")
    )

    fct = build_fct_orders(orders, items, payments)
    row = fct.first()
    assert row["items"] == 1
    assert float(row["item_revenue"]) == 10.0
    assert float(row["payment_total"]) == 12.0

    agg = build_agg_sales_daily(fct).first()
    assert agg["orders"] == 1
    assert float(agg["revenue"]) == 10.0
