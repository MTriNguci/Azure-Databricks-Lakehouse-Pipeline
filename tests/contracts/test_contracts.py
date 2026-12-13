"""Contract tests: run without Spark, so CI catches schema edits fast."""

import csv
import json
from pathlib import Path

import pytest

from lib.contracts import check_header, classify_type_change, load_contract

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"

CASES = [
    ("orders", "orders_sample.csv"),
    ("customers", "customers_sample.csv"),
    ("products", "products_sample.csv"),
    ("order_items", "order_items_sample.csv"),
    ("payments", "payments_sample.csv"),
    ("events", "events_sample.jsonl"),
]


def read_header(path: Path) -> list[str]:
    if path.suffix == ".jsonl":
        with path.open(encoding="utf-8") as fh:
            return list(json.loads(fh.readline()).keys())
    with path.open(newline="", encoding="utf-8") as fh:
        return next(csv.reader(fh))


@pytest.mark.parametrize(("contract_name", "fixture"), CASES)
def test_fixture_headers_match_contracts(contract_name: str, fixture: str) -> None:
    contract = load_contract(contract_name)
    report = check_header(contract, read_header(FIXTURES / fixture))
    assert not report.missing, report.summary()
    assert not report.extra, report.summary()


def test_missing_column_is_breaking() -> None:
    contract = load_contract("orders")
    header = [c for c in contract.column_names if c != "order_status"]
    report = check_header(contract, header)
    assert report.is_breaking
    assert report.missing == ("order_status",)


def test_extra_column_is_not_breaking() -> None:
    contract = load_contract("orders")
    header = list(contract.column_names) + ["coupon_code"]
    report = check_header(contract, header)
    assert not report.is_breaking
    assert report.extra == ("coupon_code",)


def test_type_policy() -> None:
    assert classify_type_change("int", "bigint") == "auto_evolve"
    assert classify_type_change("string", "date") == "stop"
    assert classify_type_change("string", "string") == "none"
