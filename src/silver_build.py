"""Silver build: typed, deduped, conformed Delta tables (PySpark DataFrame API)."""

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

from lib.delta import create_or_merge  # noqa: E402
from lib.pipeline_transforms import (  # noqa: E402
    SILVER_STAGES,
    dedupe_latest,
    ensure_ingest_metadata,
)
from lib.spark import get_spark  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="ecommerce")
    parser.add_argument("--run_date", default="")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    spark = get_spark("silver_build")
    for table, (keys, transform) in SILVER_STAGES.items():
        bronze = ensure_ingest_metadata(spark.table(f"{args.catalog}.bronze.{table}_raw"))
        deduped = dedupe_latest(transform(bronze), keys)
        target = f"{args.catalog}.silver.{table}"
        action = create_or_merge(
            spark,
            deduped,
            target,
            keys,
            update_condition="s._ingest_ts > t._ingest_ts",
        )
        print(f"{action} {target} rows={spark.table(target).count()}")


if __name__ == "__main__":
    main()
