from pathlib import Path

import pytest

from lakehouse.contracts import Contract, ContractError, apply_contract

ROOT = Path(__file__).resolve().parents[1]
CLAIMS = Contract.load(ROOT / "contracts" / "claims.yaml")

GOOD = ("C1", "M1", "PHARMACY", "2026-02-01", "10.00", "5.00", "PAID", "2026-02-01T10:00:00")
COLS = ["claim_id", "member_id", "claim_type", "service_date", "billed_amount", "paid_amount", "status", "updated_at"]


def test_valid_row_passes(spark):
    valid, bad = apply_contract(spark.createDataFrame([GOOD], COLS), CLAIMS)
    assert valid.count() == 1 and bad.count() == 0


@pytest.mark.parametrize(
    "idx,value,reason",
    [(1, "", "member_id_is_null"), (6, "UNKNOWN", "status_not_allowed"), (5, "-1.00", "paid_amount_below_min")],
)
def test_bad_rows_are_quarantined_with_reason(spark, idx, value, reason):
    row = list(GOOD)
    row[idx] = value
    valid, bad = apply_contract(spark.createDataFrame([tuple(row)], COLS), CLAIMS)
    assert valid.count() == 0
    assert reason in bad.first()["_dq_reasons"]


def test_missing_column_raises(spark):
    df = spark.createDataFrame([GOOD], COLS).drop("status")
    with pytest.raises(ContractError):
        apply_contract(df, CLAIMS)
