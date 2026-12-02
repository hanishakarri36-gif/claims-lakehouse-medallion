from datetime import date

from pyspark.sql import Row

from lakehouse.layers import dedupe_latest, gold_member_month, mask_pii


def test_dedupe_keeps_latest_version(spark):
    df = spark.createDataFrame(
        [("C1", "PENDING", "2026-01-01T00:00:00"), ("C1", "PAID", "2026-01-03T00:00:00"), ("C2", "PAID", "2026-01-02T00:00:00")],
        ["claim_id", "status", "updated_at"],
    )
    out = {r.claim_id: r.status for r in dedupe_latest(df, ["claim_id"], "updated_at").collect()}
    assert out == {"C1": "PAID", "C2": "PAID"}


def test_mask_pii_removes_direct_identifiers(spark):
    df = spark.createDataFrame([Row(member_id="M1", first_name="A", last_name="B", ssn="900-00-0001",
                                    date_of_birth=date(1990, 5, 1))])
    out = mask_pii(df, salt="test-salt")
    assert set(out.columns) == {"member_id", "ssn_token", "birth_year"}
    r = out.first()
    assert r.birth_year == 1990 and len(r.ssn_token) == 64 and "900" not in r.ssn_token


def test_gold_member_month_paid_and_denial_rate(spark):
    claims = spark.createDataFrame(
        [("M1", date(2026, 3, 2), 100.0, 80.0, "PAID"), ("M1", date(2026, 3, 9), 50.0, 0.0, "DENIED")],
        ["member_id", "service_date", "billed_amount", "paid_amount", "status"],
    )
    members = spark.createDataFrame([("M1", "PPO-GOLD", "WA", 1990)], ["member_id", "plan_code", "state", "birth_year"])
    r = gold_member_month(claims, members).first()
    assert (r.claim_count, float(r.paid_amount), r.denied_count, r.denial_rate) == (2, 80.0, 1, 0.5)
