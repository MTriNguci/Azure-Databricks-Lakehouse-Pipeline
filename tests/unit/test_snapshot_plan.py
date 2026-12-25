from __future__ import annotations

from ingest.snapshot_plan import assign_order_dates, simulation_dates


def test_simulation_dates():
    assert simulation_dates("2026-12-23", 3) == ["2026-12-23", "2026-12-24", "2026-12-25"]


def test_assign_order_dates_splits_by_timestamp():
    orders = [
        {"order_id": "o3", "order_purchase_timestamp": "2026-01-03 00:00:00"},
        {"order_id": "o1", "order_purchase_timestamp": "2026-01-01 00:00:00"},
        {"order_id": "o2", "order_purchase_timestamp": "2026-01-02 00:00:00"},
    ]
    mapping = assign_order_dates(orders, "2026-12-23", 3)
    assert mapping == {
        "o1": "2026-12-23",
        "o2": "2026-12-24",
        "o3": "2026-12-25",
    }
