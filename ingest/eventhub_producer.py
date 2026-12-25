"""Local fallback event producer: sends dummy events to Azure Event Hubs."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "function_app"))

from events import make_event  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Send dummy events to Azure Event Hubs")
    parser.add_argument("--count", type=int, default=10, help="events per batch")
    parser.add_argument("--batches", type=int, default=1)
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between batches")
    parser.add_argument("--events-per-batch", type=int, default=0, help="alias for --count")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    count = args.events_per_batch or args.count

    connection_string = os.environ.get("EVENTHUB_PRODUCER_CONNECTION_STRING", "")
    eventhub_name = os.environ.get("EVENTHUB_NAME", "events")
    if not connection_string:
        raise SystemExit("set EVENTHUB_PRODUCER_CONNECTION_STRING")

    from azure.eventhub import EventData, EventHubProducerClient

    producer = EventHubProducerClient.from_connection_string(
        conn_str=connection_string, eventhub_name=eventhub_name
    )
    try:
        with producer:
            for index in range(args.batches):
                batch = producer.create_batch()
                for _ in range(count):
                    batch.add(EventData(json.dumps(make_event())))
                producer.send_batch(batch)
                print(f"sent {count} events (batch {index + 1}/{args.batches})")
                if index + 1 < args.batches:
                    time.sleep(args.interval)
    finally:
        pass


if __name__ == "__main__":
    main()
