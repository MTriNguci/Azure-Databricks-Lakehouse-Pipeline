"""Databricks secret lookup with an environment-variable fallback for local tests."""

from __future__ import annotations

import os


def get_secret(spark, scope: str, key: str) -> str:
    try:
        from pyspark.dbutils import DBUtils

        return DBUtils(spark).secrets.get(scope, key)
    except Exception:  # local tests / non-Databricks runtime
        value = os.environ.get(key.upper().replace("-", "_"), "")
        if value:
            return value
        raise
