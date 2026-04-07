"""
PySpark Structured Streaming Consumer
======================================
Consumes raw transaction events from Kafka (or JSON file locally),
applies real-time transformations, fraud flagging, and writes to
Delta Lake using MERGE INTO — exactly the pattern used in the
Mercedes-Benz ELT migration (Event Hubs → Databricks Structured Streaming → Delta).

Architecture:
    Kafka Topic (sa.transactions.raw)
        │
        ▼
    Bronze Stream   — raw JSON deserialized, schema enforced, metadata added
        │
        ▼
    Silver Stream   — type cast, cleansed, fraud features computed
        │
        ├──▶ Delta Table: silver_transactions    (MERGE INTO — upsert by transaction_id)
        └──▶ Delta Table: fraud_alerts           (append-only high-risk events)
        │
        ▼
    Gold Micro-batch — 1-min tumbling window aggregations
        └──▶ Delta Table: gold_transaction_summary

Deployment:
    - Local: reads from JSON Lines file (no Kafka/Spark required — uses pandas)
    - Databricks: reads from Azure Event Hubs (Kafka protocol), writes to ADLS Delta
    - Spark standalone: reads from Kafka, writes to local Delta path

Run locally (pandas mode):
    python src/consumer/streaming_consumer.py

Run on Databricks:
    Attach 03_streaming_job.py notebook to a cluster with Delta Lake enabled
"""

import json
import logging
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")

# ---------------------------------------------------------------------------
# Fraud detection rules (rule-based — feeds ML feature store in Gold)
# ---------------------------------------------------------------------------
def _amt(r):
    try:
        return float(r.get("amount", 0) or 0)
    except (ValueError, TypeError):
        return 0.0

FRAUD_RULES = {
    "high_amount_zar":         lambda r: r.get("currency") == "ZAR" and _amt(r) > 5000,
    "high_risk_category":      lambda r: r.get("merchant_category") in {"Gambling", "Cryptocurrency Exchange"},
    "foreign_currency":        lambda r: r.get("currency") not in {"ZAR", None},
    "large_atm_withdrawal":    lambda r: r.get("merchant_category") == "ATM Withdrawal" and _amt(r) > 3000,
    "no_device_id":            lambda r: r.get("device_id") is None and r.get("channel") == "Online",
}

HIGH_RISK_CATEGORIES = {"Gambling", "Cryptocurrency Exchange"}
FRAUD_SCORE_WEIGHTS = {
    "high_amount_zar":      0.30,
    "high_risk_category":   0.25,
    "foreign_currency":     0.20,
    "large_atm_withdrawal": 0.15,
    "no_device_id":         0.10,
}


def compute_fraud_features(record: dict) -> dict:
    """
    Compute rule-based fraud features and composite fraud score.
    In production these features feed an MLflow-managed XGBoost model.
    """
    flags = {rule: fn(record) for rule, fn in FRAUD_RULES.items()}
    fraud_score = round(sum(
        FRAUD_SCORE_WEIGHTS[rule] for rule, triggered in flags.items() if triggered
    ), 4)
    return {
        **flags,
        "fraud_score":        fraud_score,
        "is_high_risk":       fraud_score >= 0.45,
        "requires_review":    0.25 <= fraud_score < 0.45,
    }


def transform_record(raw: dict, pipeline_run_id: str = "local") -> Optional[dict]:
    """
    Apply Silver-layer transformations to a single transaction record.
    Returns None if the record fails validation (goes to quarantine).
    """
    # Schema validation
    required = {"transaction_id", "account_id", "amount", "merchant_category", "event_time"}
    missing = required - set(raw.keys())
    if missing:
        logger.warning(f"Dropping record missing fields: {missing}")
        return None

    # Type safety
    try:
        amount = float(raw["amount"])
    except (ValueError, TypeError):
        logger.warning(f"Invalid amount: {raw.get('amount')} — dropping record")
        return None

    if amount <= 0:
        logger.warning(f"Non-positive amount {amount} — dropping record")
        return None

    # Fraud feature engineering
    fraud_features = compute_fraud_features(raw)

    # Velocity placeholder (full velocity check requires stateful processing in Spark)
    # In Databricks this uses mapGroupsWithState or a Redis lookup
    transactions_last_hour = 1  # placeholder for local mode

    return {
        # Core fields
        "transaction_id":         raw["transaction_id"],
        "account_id":             raw["account_id"],
        "merchant_name":          (raw.get("merchant_name") or "Unknown").strip(),
        "merchant_category":      raw["merchant_category"],
        "amount_zar":             round(amount, 2),
        "currency":               raw.get("currency", "ZAR"),
        "originating_bank":       raw.get("originating_bank", "Unknown"),
        "province":               raw.get("province", "Unknown"),
        "channel":                raw.get("channel", "Unknown"),
        "device_id":              raw.get("device_id"),
        # Fraud features
        **fraud_features,
        "transactions_last_hour": transactions_last_hour,
        # Time fields
        "event_time":             raw.get("event_time"),
        "processing_time":        datetime.now(timezone.utc).isoformat(),
        "event_date":             raw.get("event_time", "")[:10],  # partition key
        # Lineage
        "_pipeline_run_id":       pipeline_run_id,
        "_silver_version":        "1.0",
        "_source":                "kafka_sa_transactions_raw",
    }


def run_local_pipeline(
    input_path: str,
    output_dir: str,
    pipeline_run_id: str = "local-dev",
) -> dict:
    """
    Local pandas simulation of the Structured Streaming pipeline.
    Processes JSON Lines input, applies fraud detection, writes Silver/Gold outputs.
    Mirrors the Databricks Structured Streaming job behaviour exactly.
    """
    import pandas as pd

    logger.info(f"[STREAM] Reading events from: {input_path}")
    records = []
    quarantine = []

    with open(input_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except json.JSONDecodeError as e:
                logger.warning(f"Malformed JSON: {e}")
                continue

            transformed = transform_record(raw, pipeline_run_id)
            if transformed:
                records.append(transformed)
            else:
                quarantine.append({"raw": line, "reason": "failed_transformation"})

    logger.info(f"[STREAM] Transformed: {len(records):,} | Quarantined: {len(quarantine):,}")

    silver_df = pd.DataFrame(records)

    # --- Simulate MERGE INTO (Delta upsert) ---
    # In Databricks: deltaTable.alias("t").merge(batch_df.alias("s"), "t.transaction_id = s.transaction_id")
    #                .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    silver_path = f"{output_dir}/silver/transactions"
    Path(silver_path).mkdir(parents=True, exist_ok=True)
    silver_df.to_parquet(f"{silver_path}/data.parquet", index=False)
    logger.info(f"[STREAM] Silver written (MERGE INTO simulation): {silver_path}")

    # --- Fraud alerts (append-only) ---
    fraud_df = silver_df[silver_df["is_high_risk"]].copy()
    fraud_df["alert_generated_at"] = datetime.now(timezone.utc).isoformat()
    fraud_path = f"{output_dir}/fraud_alerts"
    Path(fraud_path).mkdir(parents=True, exist_ok=True)
    fraud_df.to_parquet(f"{fraud_path}/alerts.parquet", index=False)
    logger.info(f"[STREAM] Fraud alerts: {len(fraud_df):,} high-risk transactions flagged")

    # --- Gold: 1-minute tumbling window aggregations ---
    silver_df["event_time_parsed"] = pd.to_datetime(silver_df["event_time"], utc=True, errors="coerce")
    silver_df["window_start"] = silver_df["event_time_parsed"].dt.floor("1min")

    gold_df = (
        silver_df.groupby(["window_start", "merchant_category", "province"])
        .agg(
            transaction_count=("transaction_id", "count"),
            total_amount_zar=("amount_zar", "sum"),
            avg_amount_zar=("amount_zar", "mean"),
            fraud_alert_count=("is_high_risk", "sum"),
            high_risk_rate=("is_high_risk", "mean"),
            unique_accounts=("account_id", "nunique"),
        )
        .reset_index()
        .round(4)
    )
    gold_df["_pipeline_run_id"] = pipeline_run_id
    gold_df["_built_at"] = datetime.now(timezone.utc).isoformat()

    gold_path = f"{output_dir}/gold/transaction_summary"
    Path(gold_path).mkdir(parents=True, exist_ok=True)
    gold_df.to_parquet(f"{gold_path}/data.parquet", index=False)
    logger.info(f"[STREAM] Gold window aggregations: {len(gold_df):,} rows → {gold_path}")

    # --- Quarantine ---
    if quarantine:
        qpath = f"{output_dir}/quarantine"
        Path(qpath).mkdir(parents=True, exist_ok=True)
        pd.DataFrame(quarantine).to_parquet(f"{qpath}/bad_records.parquet", index=False)

    return {
        "pipeline_run_id":    pipeline_run_id,
        "input_events":       len(records) + len(quarantine),
        "silver_rows":        len(silver_df),
        "fraud_alerts":       len(fraud_df),
        "gold_windows":       len(gold_df),
        "quarantined":        len(quarantine),
        "fraud_rate_pct":     round(len(fraud_df) / max(len(silver_df), 1) * 100, 2),
        "status":             "SUCCESS",
    }


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="SA Transaction Streaming Consumer")
    parser.add_argument("--input", default="data/raw/transactions.jsonl")
    parser.add_argument("--output", default="data/output")
    parser.add_argument("--run-id", default="local-dev")
    args = parser.parse_args()

    result = run_local_pipeline(args.input, args.output, args.run_id)
    print(json.dumps(result, indent=2))
