"""Source table mapping for the Azure SQL snapshot ingestion."""

from __future__ import annotations

SQL_SOURCES: dict[str, str] = {
    "orders": "orders",
    "order_items": "order_items",
    "customers": "customers",
    "products": "products",
    "payments": "payments",
}


def bronze_table(catalog: str, source: str) -> str:
    return f"{catalog}.bronze.{source}_raw"
