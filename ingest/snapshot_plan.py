"""Deterministic mapping of Olist orders to simulated daily snapshot dates."""

from __future__ import annotations

import datetime as dt


def simulation_dates(start_date: str, days: int) -> list[str]:
    start = dt.date.fromisoformat(start_date)
    return [(start + dt.timedelta(days=offset)).isoformat() for offset in range(days)]


def assign_order_dates(orders: list[dict], start_date: str, days: int) -> dict[str, str]:
    """Split orders into equal day buckets ordered by purchase timestamp and order_id."""
    if days < 1:
        raise ValueError("days must be >= 1")
    dates = simulation_dates(start_date, days)
    ordered = sorted(
        orders,
        key=lambda row: (row.get("order_purchase_timestamp") or "", row.get("order_id") or ""),
    )
    total = len(ordered)
    mapping: dict[str, str] = {}
    for index, row in enumerate(ordered):
        bucket = min(days - 1, (index * days) // max(total, 1))
        mapping[row["order_id"]] = dates[bucket]
    return mapping
