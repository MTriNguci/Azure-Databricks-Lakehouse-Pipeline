"""Delta MERGE semantics — the property the pipeline depends on."""

from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def test_merge_is_idempotent(spark, tmp_path: Path) -> None:
    path = str(tmp_path / "orders").replace("\\", "/")
    source = spark.createDataFrame(
        [
            Row(order_id="o1", order_status="created", _ingest_ts="2026-01-01 00:00:00"),
            Row(order_id="o2", order_status="shipped", _ingest_ts="2026-01-01 00:00:00"),
        ]
    ).withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))

    source.write.format("delta").mode("overwrite").save(path)

    update = spark.createDataFrame(
        [Row(order_id="o1", order_status="delivered", _ingest_ts="2026-01-02 00:00:00")]
    ).withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))
    update.createOrReplaceTempView("stage")

    merge_sql = f"""
        MERGE INTO delta.`{path}` AS t
        USING stage AS s
        ON t.order_id = s.order_id
        WHEN MATCHED AND s._ingest_ts > t._ingest_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    spark.sql(merge_sql)
    spark.sql(merge_sql)  # second run must not duplicate or regress

    result = spark.read.format("delta").load(path)
    assert result.count() == 2
    assert result.filter("order_id = 'o1'").first()["order_status"] == "delivered"
