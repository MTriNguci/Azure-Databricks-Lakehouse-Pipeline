"""Dummy e-commerce event factory shared by the Azure Function and the local producer."""

from __future__ import annotations

import datetime as dt
import random
import uuid

EVENT_TYPES = ("page_view", "add_to_cart", "checkout_started", "order_created", "order_paid")
STATES = ("SP", "RJ", "MG", "RS", "PR", "BA", "SC")


def make_event(now: dt.datetime | None = None) -> dict:
    now = now or dt.datetime.now(dt.timezone.utc)
    event_type = random.choice(EVENT_TYPES)
    event = {
        "event_id": str(uuid.uuid4()),
        "event_ts": now.isoformat(timespec="milliseconds"),
        "event_type": event_type,
        "session_id": str(uuid.uuid4()),
        "schema_version": 1,
        "state": random.choice(STATES),
        "amount": round(random.uniform(10, 900), 2) if event_type.startswith("order") else None,
        "product_id": f"p{random.randrange(2000):04d}",
    }
    if event_type.startswith("order"):
        event["order_id"] = f"o{random.randrange(99999):05d}"
    return event
