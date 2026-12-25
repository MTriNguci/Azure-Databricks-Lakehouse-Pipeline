"""Event Hubs payload parsing with Spark DataFrame functions."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lib.schemas import EVENTS

EVENT_COLUMNS = [field.name for field in EVENTS.fields]


def parse_eventhub_df(df: DataFrame) -> DataFrame:
    """Parse the Event Hubs ``body`` JSON into the shared event schema."""
    parsed = F.from_json(F.col("body").cast("string"), EVENTS)
    selected = [parsed.getField(name).alias(name) for name in EVENT_COLUMNS]
    out = df.select(*selected)
    return (
        out.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_record_hash", F.xxhash64(*[F.col(name) for name in EVENT_COLUMNS]))
        .withColumn("_source", F.lit("eventhub"))
        .withColumn("_schema_version", F.coalesce(F.col("schema_version"), F.lit(1)))
    )
