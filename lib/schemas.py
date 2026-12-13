"""Explicit Spark schemas for the raw Olist sources and the event stream.

Bronze keeps source columns as text; the schemas describe the *source* shape so
the reader never infers types from a sample of rows.
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ORDERS_RAW = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_status", StringType(), False),
        StructField("order_purchase_timestamp", StringType(), False),
        StructField("order_approved_at", StringType(), True),
        StructField("order_delivered_carrier_date", StringType(), True),
        StructField("order_delivered_customer_date", StringType(), True),
        StructField("order_estimated_delivery_date", StringType(), False),
    ]
)

CUSTOMERS_RAW = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("customer_unique_id", StringType(), False),
        StructField("customer_zip_code_prefix", StringType(), True),
        StructField("customer_city", StringType(), True),
        StructField("customer_state", StringType(), True),
    ]
)

PRODUCTS_RAW = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("product_category_name", StringType(), True),
        StructField("product_name_lenght", StringType(), True),
        StructField("product_description_lenght", StringType(), True),
        StructField("product_photos_qty", StringType(), True),
        StructField("product_weight_g", StringType(), True),
        StructField("product_length_cm", StringType(), True),
        StructField("product_height_cm", StringType(), True),
        StructField("product_width_cm", StringType(), True),
    ]
)

ORDER_ITEMS_RAW = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("order_item_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("seller_id", StringType(), False),
        StructField("shipping_limit_date", StringType(), True),
        StructField("price", StringType(), False),
        StructField("freight_value", StringType(), False),
    ]
)

PAYMENTS_RAW = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("payment_sequential", StringType(), False),
        StructField("payment_type", StringType(), True),
        StructField("payment_installments", StringType(), True),
        StructField("payment_value", StringType(), False),
    ]
)

EVENTS = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_ts", TimestampType(), True),
        StructField("event_type", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("schema_version", IntegerType(), True),
        StructField("state", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("order_id", StringType(), True),
    ]
)

# CSV sources: table -> (schema, file name)
CSV_SOURCES = {
    "orders": (ORDERS_RAW, "olist_orders_dataset.csv"),
    "order_items": (ORDER_ITEMS_RAW, "olist_order_items_dataset.csv"),
    "customers": (CUSTOMERS_RAW, "olist_customers_dataset.csv"),
    "products": (PRODUCTS_RAW, "olist_products_dataset.csv"),
    "payments": (PAYMENTS_RAW, "olist_order_payments_dataset.csv"),
}
