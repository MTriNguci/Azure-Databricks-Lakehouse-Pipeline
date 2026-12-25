"""Ingest dummy streaming events from Azure Event Hubs into bronze Delta."""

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

from lib.events import parse_eventhub_df  # noqa: E402
from lib.secrets import get_secret  # noqa: E402
from lib.spark import get_spark  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--checkpoint_base", default="/Volumes/ecommerce/bronze/checkpoints")
    parser.add_argument("--secret_scope", default="ecommerce")
    parser.add_argument("--connection_string_key", default="eventhub-connection-string")
    parser.add_argument("--consumer_group_key", default="eventhub-consumer-group")
    parser.add_argument("--starting_position", default="earliest")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    spark = get_spark("ingest_eventhub")
    connection_string = get_secret(spark, args.secret_scope, args.connection_string_key)
    # EventHubsConf.fromOptions decrypts this option; use the connector's own encryptor.
    connection_string = spark.sparkContext._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(
        connection_string
    )
    consumer_group = get_secret(spark, args.secret_scope, args.consumer_group_key)

    starting_position = (
        '{"offset":"-1","seqNo":-1,"enqueuedTime":null,"isInclusive":true}'
        if args.starting_position == "earliest"
        else '{"offset":"@latest","seqNo":null,"enqueuedTime":null,"isInclusive":true}'
    )

    stream = (
        spark.readStream.format("eventhubs")
        .option("eventhubs.connectionString", connection_string)
        .option("eventhubs.consumerGroup", consumer_group)
        .option("eventhubs.startingPosition", starting_position)
        .load()
    )
    events = parse_eventhub_df(stream)

    checkpoint = f"{args.checkpoint_base}/eventhub_events"
    query = (
        events.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(f"{args.catalog}.bronze.events_raw")
    )
    query.awaitTermination()
    target = f"{args.catalog}.bronze.events_raw"
    print(f"events ingested into {target}; rows={spark.table(target).count()}")


if __name__ == "__main__":
    main()
