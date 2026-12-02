"""Bronze, silver and gold transformations (pure functions over DataFrames)."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .contracts import Contract, apply_contract


def to_bronze(df: DataFrame, source: str, batch_id: str) -> DataFrame:
    """Raw data as delivered, plus ingestion lineage columns. No business logic."""
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def dedupe_latest(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep the most recent version of each business key (handles re-deliveries)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def mask_pii(df: DataFrame, salt: str) -> DataFrame:
    """Replace direct identifiers with salted hashes; keep birth year only."""
    out = df
    if "ssn" in df.columns:
        out = out.withColumn("ssn_token", F.sha2(F.concat(F.lit(salt), F.col("ssn")), 256)).drop("ssn")
    for c in ("first_name", "last_name"):
        if c in out.columns:
            out = out.drop(c)
    if "date_of_birth" in out.columns:
        out = out.withColumn("birth_year", F.year("date_of_birth")).drop("date_of_birth")
    return out


def to_silver(bronze: DataFrame, contract: Contract, order_col: str | None = None,
              salt: str | None = None) -> tuple[DataFrame, DataFrame]:
    valid, quarantine = apply_contract(bronze, contract)
    if order_col:
        valid = dedupe_latest(valid, contract.primary_key, order_col)
    else:
        valid = valid.dropDuplicates(contract.primary_key)
    if salt is not None:
        valid = mask_pii(valid, salt)
    return valid, quarantine


def gold_member_month(claims: DataFrame, members: DataFrame) -> DataFrame:
    """Member-month claims KPIs used by analytics and actuarial teams."""
    c = claims.withColumn("service_month", F.date_trunc("month", "service_date").cast("date"))
    agg = c.groupBy("member_id", "service_month").agg(
        F.count("*").alias("claim_count"),
        F.sum("billed_amount").alias("billed_amount"),
        F.sum(F.when(F.col("status") == "PAID", F.col("paid_amount")).otherwise(0)).alias("paid_amount"),
        F.sum(F.when(F.col("status") == "DENIED", 1).otherwise(0)).alias("denied_count"),
    )
    return (
        agg.join(members.select("member_id", "plan_code", "state", "birth_year"), "member_id", "left")
        .withColumn("denial_rate", F.round(F.col("denied_count") / F.col("claim_count"), 4))
        .withColumn("paid_amount", F.round("paid_amount", 2))
        .withColumn("billed_amount", F.round("billed_amount", 2))
    )


def gold_plan_summary(member_month: DataFrame) -> DataFrame:
    return member_month.groupBy("plan_code", "service_month").agg(
        F.countDistinct("member_id").alias("utilizing_members"),
        F.sum("claim_count").alias("claims"),
        F.round(F.sum("paid_amount"), 2).alias("paid_amount"),
        F.round(F.sum("denied_count") / F.sum("claim_count"), 4).alias("denial_rate"),
    )
