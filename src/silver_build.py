"""Silver build: typed, deduped, validated Delta tables (MERGE)."""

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

from lib.spark import get_spark

# table -> (select expression, natural keys)
STAGES = {
    "orders": (
        """
        SELECT order_id, customer_id, lower(trim(order_status)) AS order_status,
               to_timestamp(order_purchase_timestamp) AS order_ts,
               to_timestamp(order_approved_at) AS approved_ts,
               to_timestamp(order_delivered_customer_date) AS delivered_ts,
               to_date(order_purchase_timestamp) AS order_date,
               datediff(to_date(order_delivered_customer_date),
                        to_date(order_purchase_timestamp)) AS delivery_days,
               to_date(order_delivered_customer_date) >
                 to_date(order_estimated_delivery_date) AS is_late,
               _ingest_ts, _schema_version
        FROM {catalog}.bronze.orders_raw
        """,
        ["order_id"],
    ),
    "customers": (
        """
        SELECT customer_id, customer_unique_id, trim(customer_city) AS customer_city,
               upper(trim(customer_state)) AS customer_state,
               _ingest_ts, _schema_version
        FROM {catalog}.bronze.customers_raw
        """,
        ["customer_id"],
    ),
    "products": (
        """
        SELECT product_id, coalesce(product_category_name, 'unknown') AS product_category_name,
               cast(product_weight_g AS int) AS product_weight_g,
               _ingest_ts, _schema_version
        FROM {catalog}.bronze.products_raw
        """,
        ["product_id"],
    ),
    "order_items": (
        """
        SELECT order_id, order_item_id, product_id, seller_id,
               cast(price AS decimal(12,2)) AS price,
               cast(freight_value AS decimal(12,2)) AS freight_value,
               _ingest_ts, _schema_version
        FROM {catalog}.bronze.order_items_raw
        """,
        ["order_id", "order_item_id"],
    ),
    "payments": (
        """
        SELECT order_id, payment_sequential, lower(trim(payment_type)) AS payment_type,
               cast(payment_installments AS int) AS payment_installments,
               cast(payment_value AS decimal(12,2)) AS payment_value,
               _ingest_ts, _schema_version
        FROM {catalog}.bronze.payments_raw
        """,
        ["order_id", "payment_sequential"],
    ),
    "events": (
        """
        SELECT event_id, event_ts, event_type, session_id, schema_version, state,
               amount, product_id, order_id, current_timestamp() AS _ingest_ts, 1 AS _schema_version
        FROM {catalog}.bronze.events_raw
        """,
        ["event_id"],
    ),
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--run_date", default="")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    spark = get_spark("silver_build")

    for table, (select_sql, keys) in STAGES.items():
        deduped = f"""
            SELECT * FROM (
              SELECT *, row_number() OVER (
                PARTITION BY {', '.join(keys)} ORDER BY _ingest_ts DESC
              ) AS rn
              FROM ({select_sql.format(catalog=args.catalog)}) s
            ) WHERE rn = 1
        """
        df = spark.sql(deduped).drop("rn")
        df.createOrReplaceTempView(f"stage_{table}")
        target = f"{args.catalog}.silver.{table}"
        if not spark.catalog.tableExists(target):
            df.write.format("delta").saveAsTable(target)
            print(f"created {target}")
            continue
        on_clause = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING stage_{table} s
            ON {on_clause}
            WHEN MATCHED AND s._ingest_ts > t._ingest_ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        print(f"merged {target}")


if __name__ == "__main__":
    main()
