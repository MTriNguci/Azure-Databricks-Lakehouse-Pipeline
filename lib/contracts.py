"""Schema contracts and drift classification.

Pure Python so the same logic can run in CI, in a Glue job and in a test.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

CONTRACT_DIR = Path(__file__).resolve().parent.parent / "contracts"


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True
    enum: tuple[str, ...] = ()


@dataclass(frozen=True)
class Contract:
    name: str
    version: int
    primary_key: tuple[str, ...]
    columns: dict[str, Column] = field(default_factory=dict)

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(self.columns)


@dataclass(frozen=True)
class DriftReport:
    table: str
    missing: tuple[str, ...]
    extra: tuple[str, ...]

    @property
    def is_breaking(self) -> bool:
        """A missing column changes the meaning of a row; extra columns do not."""
        return bool(self.missing)

    def summary(self) -> str:
        if not self.missing and not self.extra:
            return f"{self.table}: no drift"
        parts = []
        if self.missing:
            parts.append("missing=" + ",".join(self.missing))
        if self.extra:
            parts.append("extra=" + ",".join(self.extra))
        return f"{self.table}: " + " ".join(parts)


def load_contract(name_or_path: str | Path) -> Contract:
    """Load a contract by name (``orders``) or by path."""
    path = Path(name_or_path)
    if not path.suffix:
        path = CONTRACT_DIR / f"{path.name}.json"
    raw = json.loads(path.read_text(encoding="utf-8"))
    columns = {}
    for col in raw["columns"]:
        columns[col["name"]] = Column(
            name=col["name"],
            type=col["type"],
            nullable=col.get("nullable", True),
            enum=tuple(col.get("enum", ())),
        )
    return Contract(
        name=raw["name"],
        version=int(raw["version"]),
        primary_key=tuple(raw["primary_key"]),
        columns=columns,
    )


def check_header(contract: Contract, header: list[str]) -> DriftReport:
    """Compare a CSV header (or DataFrame column list) against the contract.

    Order is deliberately ignored: only presence/absence matters.
    """
    expected = set(contract.column_names)
    actual = set(header)
    return DriftReport(
        table=contract.name,
        missing=tuple(sorted(expected - actual)),
        extra=tuple(sorted(actual - expected)),
    )


def classify_type_change(old: str, new: str) -> str:
    """Return the policy label for a type change.

    additive/safe widening -> ``auto_evolve``; anything else -> ``stop``.
    """
    widening = {
        ("int", "bigint"),
        ("int", "decimal"),
        ("float", "double"),
        ("string", "timestamp"),
    }
    if (old, new) in widening:
        return "auto_evolve"
    if old == new:
        return "none"
    return "stop"
