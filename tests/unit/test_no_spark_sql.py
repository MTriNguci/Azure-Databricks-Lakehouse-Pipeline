"""Guard: pipeline code must use the PySpark DataFrame API, not spark.sql()."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_no_spark_sql_in_pipeline_code():
    offenders = []
    for folder in ("src", "lib"):
        for path in (ROOT / folder).rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            if "spark.sql(" in text:
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []
