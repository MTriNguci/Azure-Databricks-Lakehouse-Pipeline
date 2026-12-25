"""Azure Function: timer-triggered dummy event producer for Event Hubs."""

from __future__ import annotations

import json
import logging
import os

import azure.functions as func
from azure.eventhub import EventData, EventHubProducerClient
from events import make_event

app = func.FunctionApp()

EVENTS_PER_RUN = int(os.environ.get("EVENTS_PER_RUN", "5"))


@app.timer_trigger(
    schedule="0 */1 * * * *",
    arg_name="timer",
    run_on_startup=False,
    use_monitor=False,
)
def event_producer(timer: func.TimerRequest) -> None:
    connection_string = os.environ["EVENTHUB_PRODUCER_CONNECTION_STRING"]
    eventhub_name = os.environ["EVENTHUB_NAME"]
    events = [make_event() for _ in range(EVENTS_PER_RUN)]
    producer = EventHubProducerClient.from_connection_string(
        conn_str=connection_string, eventhub_name=eventhub_name
    )
    try:
        with producer:
            batch = producer.create_batch()
            for event in events:
                batch.add(EventData(json.dumps(event)))
            producer.send_batch(batch)
    finally:
        logging.info("sent %s events to %s", len(events), eventhub_name)
