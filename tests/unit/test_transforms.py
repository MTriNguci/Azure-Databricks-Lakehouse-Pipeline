import pytest

pytest.importorskip("pyspark")

from chispa.dataframe_comparer import assert_df_equality  # noqa: E402
from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lib.transforms import add_ingest_metadata, dedupe_latest, normalise_orders  # noqa: E402


def test_normalise_orders_trims_and_lowercases(spark):
    src = spark.createDataFrame(
        [("o1", "DELIVERED"), ("o2", "  Shipped ")],
        "order_id string, order_status string",
    )
    expected = spark.createDataFrame(
        [("o1", "delivered"), ("o2", "shipped")],
        "order_id string, order_status string",
    )
    assert_df_equality(normalise_orders(src), expected, ignore_nullable=True)


def test_add_ingest_metadata_adds_provenance(spark):
    src = spark.createDataFrame([("o1", "created")], "order_id string, order_status string")
    out = add_ingest_metadata(src, schema_version=3)
    assert {"_ingest_ts", "_source_file", "_record_hash", "_schema_version"} <= set(out.columns)
    assert out.select("_schema_version").first()[0] == 3
    assert out.count() == 1


def test_dedupe_keeps_newest_ingest(spark):
    rows = [
        Row(order_id="o1", order_status="created", ts="2026-01-01 00:00:00", _record_hash=1),
        Row(order_id="o1", order_status="delivered", ts="2026-01-02 00:00:00", _record_hash=2),
        Row(order_id="o2", order_status="shipped", ts="2026-01-01 00:00:00", _record_hash=3),
    ]
    src = spark.createDataFrame(rows).withColumn("_ingest_ts", F.to_timestamp("ts")).drop("ts")
    out = dedupe_latest(src, ["order_id"])
    assert out.count() == 2
    assert out.filter("order_id = 'o1'").first()["order_status"] == "delivered"
