"""Load Olist CSV tables into Azure SQL as simulated daily snapshots.

Each run can load one simulated date (``--date``) or all simulated dates.  Rows are
partitioned deterministically by order purchase time, and every source table receives
an ``ingest_date`` column so the Databricks JDBC ingestion can read one day at a time.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.snapshot_plan import assign_order_dates, simulation_dates  # noqa: E402
from lib.contracts import check_header, load_contract  # noqa: E402

SQL_TABLES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
}


def read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def clean(value: str | None) -> str | None:
    if value is None or value == "":
        return None
    return value


def load_rows(raw_dir: Path, start_date: str, days: int, only_date: str | None, limit: int | None):
    """Read CSVs and return table -> list of (ingest_date, values tuple) plus date counts."""
    tables: dict[str, tuple[list[str], list[tuple[str, tuple]]]] = {}
    source_rows: dict[str, list[dict]] = {}
    for name, filename in SQL_TABLES.items():
        path = raw_dir / filename
        rows = read_csv(path)
        contract = load_contract(name)
        report = check_header(contract, list(rows[0].keys()) if rows else [])
        if report.is_breaking:
            raise SystemExit(f"breaking schema in {path.name}: {report.summary()}")
        source_rows[name] = rows

    if limit:
        # Keep a coherent relational subset: first N orders plus their linked rows.
        orders = source_rows["orders"][:limit]
        order_ids = {row["order_id"] for row in orders}
        customer_ids = {row["customer_id"] for row in orders}
        source_rows["orders"] = orders
        source_rows["order_items"] = [
            row for row in source_rows["order_items"] if row["order_id"] in order_ids
        ]
        source_rows["payments"] = [
            row for row in source_rows["payments"] if row["order_id"] in order_ids
        ]
        source_rows["customers"] = [
            row for row in source_rows["customers"] if row["customer_id"] in customer_ids
        ]
        product_ids = {row["product_id"] for row in source_rows["order_items"]}
        source_rows["products"] = [
            row for row in source_rows["products"] if row["product_id"] in product_ids
        ]

    dates = simulation_dates(start_date, days)
    order_dates = assign_order_dates(source_rows["orders"], start_date, days)

    def order_date(order_id: str) -> str:
        return order_dates.get(order_id, dates[-1])

    customer_dates: dict[str, str] = {}
    for row in source_rows["orders"]:
        date = order_date(row["order_id"])
        customer_id = row["customer_id"]
        if customer_id not in customer_dates or date < customer_dates[customer_id]:
            customer_dates[customer_id] = date

    order_items_by_order: dict[str, list[dict]] = {}
    for row in source_rows["order_items"]:
        order_items_by_order.setdefault(row["order_id"], []).append(row)
    product_dates: dict[str, str] = {}
    for row in source_rows["order_items"]:
        product_id = row["product_id"]
        date = order_date(row["order_id"])
        if product_id not in product_dates or date < product_dates[product_id]:
            product_dates[product_id] = date

    def row_date(table: str, row: dict) -> str:
        if table == "orders":
            return order_date(row["order_id"])
        if table in ("order_items", "payments"):
            return order_date(row["order_id"])
        if table == "customers":
            return customer_dates.get(row["customer_id"], dates[-1])
        if table == "products":
            return product_dates.get(row["product_id"], dates[-1])
        raise KeyError(table)

    date_counts: dict[str, dict[str, int]] = {date: {} for date in dates}
    for name, rows in source_rows.items():
        contract = load_contract(name)
        columns = list(contract.column_names)
        values = []
        for row in rows:
            date = row_date(name, row)
            if only_date and date != only_date:
                continue
            values.append((date, *tuple(clean(row.get(col)) for col in columns)))
            date_counts.setdefault(date, {}).setdefault(name, 0)
            date_counts[date][name] += 1
        tables[name] = (columns, values)
    return tables, date_counts


def connect():
    import pyodbc

    server = os.environ.get("SQL_SERVER", "")
    database = os.environ.get("SQL_DATABASE", "sqldb-ecommerce")
    user = os.environ.get("SQL_USER", "sqladminuser")
    password = os.environ.get("SQL_PASSWORD", "")
    if not server or not password:
        raise SystemExit("set SQL_SERVER and SQL_PASSWORD")
    driver = os.environ.get("SQL_ODBC_DRIVER", "ODBC Driver 18 for SQL Server")
    connection_string = (
        f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};"
        f"UID={user};PWD={password};Encrypt=yes;TrustServerCertificate=no"
    )
    return pyodbc.connect(connection_string, autocommit=False)


def ensure_schema(cursor, reset: bool) -> None:
    if reset:
        for name in SQL_TABLES:
            cursor.execute(f"DROP TABLE IF EXISTS src.[{name}]")
        cursor.execute("DROP TABLE IF EXISTS src.[ingest_manifest]")
        cursor.execute("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'src') EXEC('CREATE SCHEMA src')")
        return
    cursor.execute("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'src') EXEC('CREATE SCHEMA src')")


def ensure_manifest(cursor) -> None:
    cursor.execute(
        "IF OBJECT_ID('src.[ingest_manifest]', 'U') IS NULL "
        "CREATE TABLE src.[ingest_manifest] "
        "(ingest_date DATE NOT NULL PRIMARY KEY, loaded_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME())"
    )


def update_manifest(cursor, dates: list[str], only_date: str | None) -> None:
    if only_date:
        cursor.execute("DELETE FROM src.[ingest_manifest] WHERE ingest_date = ?", (only_date,))
        cursor.executemany(
            "INSERT INTO src.[ingest_manifest] (ingest_date) VALUES (?)",
            [(only_date,)],
        )
    else:
        cursor.execute("DELETE FROM src.[ingest_manifest]")
        cursor.executemany(
            "INSERT INTO src.[ingest_manifest] (ingest_date) VALUES (?)",
            [(date,) for date in dates],
        )


def ensure_tables(cursor, tables) -> None:
    for name, (columns, _) in tables.items():
        cols = ", ".join(f"[{col}] NVARCHAR(255) NULL" for col in columns)
        cursor.execute(
            f"IF OBJECT_ID('src.[{name}]', 'U') IS NULL "
            f"CREATE TABLE src.[{name}] (ingest_date DATE NOT NULL, {cols}, "
            "load_ts DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME())"
        )


def upsert_date(cursor, name: str, columns: list[str], values: list[tuple], only_date: str | None) -> int:
    if only_date:
        cursor.execute(f"DELETE FROM src.[{name}] WHERE ingest_date = ?", (only_date,))
    else:
        cursor.execute(f"DELETE FROM src.[{name}]")
    if not values:
        return 0
    col_sql = ", ".join(["ingest_date"] + [f"[{col}]" for col in columns])
    placeholders = ", ".join(["?"] * (len(columns) + 1))
    cursor.fast_executemany = True
    cursor.executemany(
        f"INSERT INTO src.[{name}] ({col_sql}) VALUES ({placeholders})",
        values,
    )
    return len(values)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Load Olist CSVs into Azure SQL daily snapshots")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--start-date", default="2026-12-23")
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--date", default="", help="load only this simulation date")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--limit", type=int, default=0, help="optional row cap per CSV for quick simulation")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    tables, date_counts = load_rows(Path(args.raw_dir), args.start_date, args.days, args.date or None, args.limit or None)
    if args.date and args.date not in simulation_dates(args.start_date, args.days):
        raise SystemExit(f"--date must be one of {simulation_dates(args.start_date, args.days)}")

    conn = connect()
    try:
        cursor = conn.cursor()
        ensure_schema(cursor, args.reset)
        ensure_manifest(cursor)
        ensure_tables(cursor, tables)
        for name, (columns, values) in tables.items():
            count = upsert_date(cursor, name, columns, values, args.date or None)
            print(f"{name}: {count} rows")
        update_manifest(cursor, simulation_dates(args.start_date, args.days), args.date or None)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print("simulation dates:", simulation_dates(args.start_date, args.days))
    for date, counts in sorted(date_counts.items()):
        print(date, counts)


if __name__ == "__main__":
    main()
