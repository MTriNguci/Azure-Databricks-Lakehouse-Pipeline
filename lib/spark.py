"""Spark session helpers.

Locally (Docker image) Delta is provided by the `delta-spark` package; inside
Databricks Runtime it is already on the classpath, so the import is optional.
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "ecommerce") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
    )
    try:
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except ImportError:
        return builder.getOrCreate()
