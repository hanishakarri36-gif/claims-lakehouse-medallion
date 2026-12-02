"""Data-contract driven validation for Spark DataFrames.

A contract (YAML) declares required columns, types, nullability, allowed
values, numeric ranges and the primary key. `apply_contract` splits a
DataFrame into valid rows and quarantined rows with a reason column, so bad
records never silently reach the silver layer.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class ContractError(ValueError):
    """Raised when a DataFrame is structurally incompatible with its contract."""


@dataclass(frozen=True)
class Contract:
    name: str
    primary_key: list[str]
    columns: dict

    @classmethod
    def load(cls, path: str | Path) -> "Contract":
        spec = yaml.safe_load(Path(path).read_text())
        return cls(spec["name"], spec["primary_key"], spec["columns"])


def _rules(contract: Contract) -> list[tuple[str, F.Column]]:
    rules: list[tuple[str, F.Column]] = []
    for col, spec in contract.columns.items():
        c = F.col(col)
        if not spec.get("nullable", True):
            rules.append((f"{col}_is_null", c.isNull() | (F.trim(c.cast("string")) == "")))
        if "allowed" in spec:
            rules.append((f"{col}_not_allowed", c.isNotNull() & ~c.isin(spec["allowed"])))
        if "min" in spec:
            rules.append((f"{col}_below_min", c.isNotNull() & (c < spec["min"])))
        if "max" in spec:
            rules.append((f"{col}_above_max", c.isNotNull() & (c > spec["max"])))
    return rules


def enforce_schema(df: DataFrame, contract: Contract) -> DataFrame:
    missing = [c for c in contract.columns if c not in df.columns]
    if missing:
        raise ContractError(f"{contract.name}: missing required columns {missing}")
    return df.select(
        *[F.col(c).cast(spec["type"]).alias(c) for c, spec in contract.columns.items()],
        *[c for c in df.columns if c.startswith("_")],  # keep lineage/metadata columns
    )


def apply_contract(df: DataFrame, contract: Contract) -> tuple[DataFrame, DataFrame]:
    """Return (valid, quarantined). Quarantined rows carry `_dq_reasons`."""
    typed = enforce_schema(df, contract)
    reasons = F.array_compact(
        F.array(*[F.when(cond, F.lit(name)) for name, cond in _rules(contract)])
    )
    tagged = typed.withColumn("_dq_reasons", reasons)
    valid = tagged.filter(F.size("_dq_reasons") == 0).drop("_dq_reasons")
    bad = tagged.filter(F.size("_dq_reasons") > 0)
    return valid, bad
