"""Synthetic e-commerce event generator (JSONL files).

Writes files that Auto Loader can pick up from ``raw/events/``. No Azure SDK is
needed; upload the folder with azcopy as part of the demo.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import uuid
from pathlib import Path

EVENT_TYPES = ("page_view", "add_to_cart", "checkout_started", "order_created", "order_paid")
STATES = ("SP", "RJ", "MG", "RS", "PR", "BA")


def make_event(now: dt.datetime) -> dict:
    event_type = EVENT_TYPES[uuid.uuid4().int % len(EVENT_TYPES)]
    event = {
        "event_id": str(uuid.uuid4()),
        "event_ts": now.isoformat(timespec="milliseconds"),
        "event_type": event_type,
        "session_id": str(uuid.uuid4()),
        "schema_version": 1,
        "state": STATES[uuid.uuid4().int % len(STATES)],
        "amount": round(10 + (uuid.uuid4().int % 89000) / 100, 2) if event_type.startswith("order") else None,
        "product_id": f"p{uuid.uuid4().int % 2000:04d}",
    }
    if event_type.startswith("order"):
        event["order_id"] = f"o{uuid.uuid4().int % 99999:05d}"
    return event


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic events")
    parser.add_argument("--count", type=int, default=200, help="events per file")
    parser.add_argument("--files", type=int, default=1)
    parser.add_argument("--out-dir", default="")
    args = parser.parse_args()

    now = dt.datetime.now(dt.timezone.utc)
    out_dir = Path(args.out_dir or f"data/staging/events/{now:%Y-%m-%d}")
    out_dir.mkdir(parents=True, exist_ok=True)

    for index in range(args.files):
        records = [make_event(now) for _ in range(args.count)]
        path = out_dir / f"events_{now:%H%M%S}_{index}.jsonl"
        path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
        print(f"wrote {len(records)} events to {path}")


if __name__ == "__main__":
    main()
