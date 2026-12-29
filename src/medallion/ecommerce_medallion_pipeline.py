# ruff: noqa: F821
"""Lakeflow Spark Declarative Pipeline: Bronze sources -> Silver -> Gold.

The managed ingestion pipeline (ecommerce_raw_ingestion) and the Event Hubs stream task
produce the Bronze tables. This pipeline owns the Silver and Gold transformations so the
whole medallion flow is visible in one Lakeflow pipeline graph.
"""

from __future__ import annotations

try:  # DBR 16+ / Lakeflow pipelines
    from pyspark import pipelines as dp
except ImportError:  # older DLT runtimes
    import dlt as dp

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Bronze metadata and Silver transforms
# ---------------------------------------------------------------------------
def ensure_ingest_metadata(df: DataFrame) -> DataFrame:
    if "_ingest_ts" not in df.columns:
        if "load_ts" in df.columns:
            df = df.withColumn("_ingest_ts", F.col("load_ts"))
        else:
            df = df.withColumn("_ingest_ts", F.current_timestamp())
    if "_schema_version" not in df.columns:
        df = df.withColumn("_schema_version", F.lit(1))
    return df


def stage_orders(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        F.col("customer_id"),
        F.lower(F.trim(F.col("order_status"))).alias("order_status"),
        F.to_timestamp(F.col("order_purchase_timestamp")).alias("order_ts"),
        F.to_timestamp(F.col("order_approved_at")).alias("approved_ts"),
        F.to_timestamp(F.col("order_delivered_customer_date")).alias("delivered_ts"),
        F.to_date(F.col("order_purchase_timestamp")).alias("order_date"),
        F.datediff(
            F.to_date(F.col("order_delivered_customer_date")),
            F.to_date(F.col("order_purchase_timestamp")),
        ).alias("delivery_days"),
        (
            F.to_date(F.col("order_delivered_customer_date"))
            > F.to_date(F.col("order_estimated_delivery_date"))
        ).alias("is_late"),
        F.col("_ingest_ts"),
        F.col("_schema_version"),
    )


def stage_customers(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("customer_id"),
        F.col("customer_unique_id"),
        F.trim(F.col("customer_city")).alias("customer_city"),
        F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
        F.col("_ingest_ts"),
        F.col("_schema_version"),
    )


def stage_products(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("product_id"),
        F.coalesce(F.col("product_category_name"), F.lit("unknown")).alias("product_category_name"),
        F.col("product_weight_g").cast("int").alias("product_weight_g"),
        F.col("_ingest_ts"),
        F.col("_schema_version"),
    )


def stage_order_items(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        F.col("order_item_id"),
        F.col("product_id"),
        F.col("seller_id"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
        F.col("_ingest_ts"),
        F.col("_schema_version"),
    )


def stage_payments(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        F.col("payment_sequential"),
        F.lower(F.trim(F.col("payment_type"))).alias("payment_type"),
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
        F.col("_ingest_ts"),
        F.col("_schema_version"),
    )


def stage_events(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("event_id"),
        F.col("event_ts"),
        F.col("event_type"),
        F.col("session_id"),
        F.col("schema_version"),
        F.col("state"),
        F.col("amount"),
        F.col("product_id"),
        F.col("order_id"),
        F.col("_ingest_ts"),
        F.lit(1).alias("_schema_version"),
    )


def dedupe_latest(df: DataFrame, keys: list[str]) -> DataFrame:
    window = Window.partitionBy(*keys).orderBy(F.col("_ingest_ts").desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_fct_orders(orders: DataFrame, order_items: DataFrame, payments: DataFrame) -> DataFrame:
    order_side = orders.select(
        "order_id",
        "customer_id",
        "order_date",
        "order_status",
        "delivery_days",
        "is_late",
        F.col("_ingest_ts").alias("_order_ingest_ts"),
    )
    item_side = order_items.select("order_id", "order_item_id", "price", "freight_value")
    payment_side = payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("payment_value")
    )
    joined = order_side.join(item_side, "order_id", "left").join(payment_side, "order_id", "left")
    return joined.groupBy(
        "order_id", "customer_id", "order_date", "order_status", "delivery_days", "is_late"
    ).agg(
        F.count("order_item_id").alias("items"),
        F.coalesce(F.sum("price"), F.lit(0)).cast("decimal(14,2)").alias("item_revenue"),
        F.coalesce(F.sum("freight_value"), F.lit(0)).cast("decimal(14,2)").alias("freight"),
        F.coalesce(F.max("payment_value"), F.lit(0)).cast("decimal(14,2)").alias("payment_total"),
        F.max("_order_ingest_ts").alias("_ingest_ts"),
    )


def build_agg_sales_daily(fct_orders: DataFrame) -> DataFrame:
    return (
        fct_orders.filter(F.col("order_date").isNotNull())
        .groupBy("order_date")
        .agg(
            F.count(F.lit(1)).alias("orders"),
            F.sum("items").alias("items"),
            F.sum("item_revenue").alias("revenue"),
            F.sum("freight").alias("freight"),
        )
    )


# ---------------------------------------------------------------------------
# Pipeline datasets
# ---------------------------------------------------------------------------
SILVER_TABLES = {
    "orders": (["order_id"], stage_orders),
    "customers": (["customer_id"], stage_customers),
    "products": (["product_id"], stage_products),
    "order_items": (["order_id", "order_item_id"], stage_order_items),
    "payments": (["order_id", "payment_sequential"], stage_payments),
    "events": (["event_id"], stage_events),
}


def _bronze(name: str) -> DataFrame:
    return ensure_ingest_metadata(spark.read.table(f"ecommerce.bronze.{name}_raw"))


@dp.table(name="orders", comment="Silver orders")
def silver_orders() -> DataFrame:
    keys, transform = SILVER_TABLES["orders"]
    return dedupe_latest(transform(_bronze("orders")), keys)


@dp.table(name="customers", comment="Silver customers")
def silver_customers() -> DataFrame:
    keys, transform = SILVER_TABLES["customers"]
    return dedupe_latest(transform(_bronze("customers")), keys)


@dp.table(name="products", comment="Silver products")
def silver_products() -> DataFrame:
    keys, transform = SILVER_TABLES["products"]
    return dedupe_latest(transform(_bronze("products")), keys)


@dp.table(name="order_items", comment="Silver order items")
def silver_order_items() -> DataFrame:
    keys, transform = SILVER_TABLES["order_items"]
    return dedupe_latest(transform(_bronze("order_items")), keys)


@dp.table(name="payments", comment="Silver payments")
def silver_payments() -> DataFrame:
    keys, transform = SILVER_TABLES["payments"]
    return dedupe_latest(transform(_bronze("payments")), keys)


@dp.table(name="events", comment="Silver events")
def silver_events() -> DataFrame:
    keys, transform = SILVER_TABLES["events"]
    return dedupe_latest(transform(_bronze("events")), keys)


@dp.table(name="ecommerce.gold.fct_orders", comment="Gold order facts")
def gold_fct_orders() -> DataFrame:
    orders = spark.read.table("ecommerce.silver.orders")
    order_items = spark.read.table("ecommerce.silver.order_items")
    payments = spark.read.table("ecommerce.silver.payments")
    return build_fct_orders(orders, order_items, payments)


@dp.table(name="ecommerce.gold.agg_sales_daily", comment="Gold daily sales aggregate")
def gold_agg_sales_daily() -> DataFrame:
    fct_orders = spark.read.table("ecommerce.gold.fct_orders")
    return build_agg_sales_daily(fct_orders)
