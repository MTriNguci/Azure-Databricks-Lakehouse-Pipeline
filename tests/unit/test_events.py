from __future__ import annotations

import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402

from lib.events import parse_eventhub_df  # noqa: E402


def test_parse_eventhub_body(spark):
    event = {
        "event_id": "e1",
        "event_ts": "2026-01-01T00:00:00.000Z",
        "event_type": "page_view",
        "session_id": "s1",
        "schema_version": 1,
        "state": "SP",
        "amount": None,
        "product_id": "p0001",
    }
    df = spark.createDataFrame([Row(body=json.dumps(event).encode("utf-8"))])
    out = parse_eventhub_df(df).first()
    assert out["event_id"] == "e1"
    assert out["event_type"] == "page_view"
    assert out["_source"] == "eventhub"
    assert out["_record_hash"] is not None


def test_parse_eventhub_malformed_body_is_kept(spark):
    df = spark.createDataFrame([Row(body=b"not-json")])
    out = parse_eventhub_df(df).first()
    assert out["event_id"] is None
    assert out["_source"] == "eventhub"
