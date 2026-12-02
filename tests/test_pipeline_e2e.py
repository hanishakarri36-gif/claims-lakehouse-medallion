import random

import pytest

from lakehouse import generate
from lakehouse.pipeline import run


def test_end_to_end_pipeline(tmp_path, monkeypatch, spark):
    rng = random.Random(7)
    members = generate.make_members(50, rng)
    generate.write(tmp_path / "landing", members, generate.make_claims(members, 400, rng, bad_ratio=0.05))
    monkeypatch.setenv("PII_SALT", "unit-test-salt")
    root = __import__("pathlib").Path(__file__).resolve().parents[1]
    cfg = {
        "landing_root": str(tmp_path / "landing"),
        "lake_root": str(tmp_path / "lake"),
        "table_format": "parquet",
        "max_quarantine_ratio": 0.2,
        "contracts": {"claims": str(root / "contracts/claims.yaml"), "members": str(root / "contracts/members.yaml")},
    }
    m = run(cfg)
    assert m["quarantined_claims"] > 0
    assert m["silver_claims"] + m["quarantined_claims"] <= m["bronze_claims"]
    gold = spark.read.parquet(str(tmp_path / "lake/gold/member_month"))
    assert gold.filter("paid_amount < 0").count() == 0
    silver_members = spark.read.parquet(str(tmp_path / "lake/silver/members"))
    assert "ssn" not in silver_members.columns


def test_missing_salt_fails_fast(monkeypatch, tmp_path):
    monkeypatch.delenv("PII_SALT", raising=False)
    with pytest.raises(RuntimeError):
        run({"landing_root": str(tmp_path), "lake_root": str(tmp_path), "contracts": {}})
