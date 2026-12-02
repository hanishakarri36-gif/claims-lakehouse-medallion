"""End-to-end medallion pipeline CLI: landing -> bronze -> silver -> gold.

Usage:
    python -m lakehouse.pipeline --config config/pipeline.yaml
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid
from pathlib import Path

import yaml
from pyspark.sql import SparkSession

from .contracts import Contract, ContractError
from .layers import gold_member_month, gold_plan_summary, to_bronze, to_silver

log = logging.getLogger("lakehouse")


def build_spark(app: str, table_format: str) -> SparkSession:
    b = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if table_format == "delta":  # requires `pip install delta-spark`
        from delta import configure_spark_with_delta_pip

        b = b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        return configure_spark_with_delta_pip(b).getOrCreate()
    return b.getOrCreate()


def run(cfg: dict) -> dict:
    fmt = cfg.get("table_format", "parquet")
    root = Path(cfg["lake_root"])
    landing = Path(cfg["landing_root"])
    salt = os.getenv(cfg.get("pii_salt_env", "PII_SALT"))
    if not salt:
        raise RuntimeError("PII salt not set. Export PII_SALT (see .env.example); never commit it.")
    spark = build_spark("claims-lakehouse", fmt)
    batch_id = uuid.uuid4().hex[:12]
    metrics: dict = {"batch_id": batch_id}

    def save(df, layer, name, mode="overwrite"):
        path = str(root / layer / name)
        df.write.mode(mode).format(fmt).save(path)
        return path

    raw_claims = spark.read.option("header", True).csv(str(landing / "claims"))
    raw_members = spark.read.json(str(landing / "members"))

    b_claims = to_bronze(raw_claims, "claims_csv", batch_id)
    b_members = to_bronze(raw_members, "members_jsonl", batch_id)
    save(b_claims, "bronze", "claims", "append")
    save(b_members, "bronze", "members", "append")

    claims_c = Contract.load(cfg["contracts"]["claims"])
    members_c = Contract.load(cfg["contracts"]["members"])
    s_claims, q_claims = to_silver(b_claims, claims_c, order_col="updated_at")
    s_members, q_members = to_silver(b_members, members_c, salt=salt)
    s_claims.cache()
    save(s_claims, "silver", "claims")
    save(s_members, "silver", "members")
    save(q_claims, "quarantine", "claims", "append")
    save(q_members, "quarantine", "members", "append")

    mm = gold_member_month(s_claims, s_members)
    save(mm, "gold", "member_month")
    save(gold_plan_summary(mm), "gold", "plan_month_summary")

    metrics.update(
        bronze_claims=b_claims.count(),
        silver_claims=s_claims.count(),
        quarantined_claims=q_claims.count(),
        silver_members=s_members.count(),
        gold_member_month_rows=mm.count(),
    )
    threshold = cfg.get("max_quarantine_ratio", 0.10)
    ratio = metrics["quarantined_claims"] / max(metrics["bronze_claims"], 1)
    metrics["quarantine_ratio"] = round(ratio, 4)
    if ratio > threshold:
        raise ContractError(f"quarantine ratio {ratio:.2%} exceeds threshold {threshold:.0%}")
    return metrics


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--config", default="config/pipeline.yaml")
    a = p.parse_args(argv)
    cfg = yaml.safe_load(Path(a.config).read_text())
    try:
        metrics = run(cfg)
    except (ContractError, RuntimeError) as exc:
        log.error("pipeline failed: %s", exc)
        return 1
    log.info("run metrics %s", json.dumps(metrics))
    return 0


if __name__ == "__main__":
    sys.exit(main())
