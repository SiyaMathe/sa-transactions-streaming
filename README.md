# 📡 Real-Time SA Financial Transaction Streaming Pipeline

> **End-to-end streaming data engineering project** implementing the ELT pattern used in production at Mercedes-Benz South Africa — Kafka → PySpark Structured Streaming → Delta Lake MERGE INTO, with real-time fraud detection.

[![CI](https://github.com/SiyaMathe/nedbank-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SiyaMathe/nedbank-streaming-pipeline/actions)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.0-blue.svg)](https://delta.io/)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-7.5-black.svg)](https://kafka.apache.org/)

---

## 🏗️ Architecture

```
SA Core Banking / Event Sources
          │
          ▼  (Kafka / Azure Event Hubs)
┌─────────────────────────────┐
│   sa.transactions.raw topic │  3 partitions, keyed by account_id
└─────────────┬───────────────┘
              │  PySpark Structured Streaming
              ▼
        🥉 Bronze Stream
        Schema enforcement · JSON deserialise · Kafka metadata
              │
              ▼
        🥈 Silver Stream
        Type casting · Fraud feature engineering · Score computation
              │
     ┌────────┼──────────────┐
     ▼        ▼              ▼
 Delta MERGE  Fraud Alerts   Gold Windows
 INTO upsert  (append-only)  (1-min tumbling)
 silver_txns  fraud_alerts   txn_summary
```

**Key pattern:** Delta Lake `MERGE INTO` replaces the legacy `ADF batch → PostgreSQL upsert` pattern, achieving:
- ✅ Exactly-once processing semantics
- ✅ Near real-time data freshness (10s micro-batches)
- ✅ ~60% cloud cost reduction (no intermediate PostgreSQL hop)
- ✅ Full ACID compliance with time-travel capability

---

## 🚀 Quick Start (local — no Kafka needed)

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Run full pipeline (generates data + processes it)
python run_pipeline.py

# 3. Run tests
pytest tests/ -v
```

**Expected output:**
```
▶  Stage 1/2 — Generating synthetic transactions
   Generated 10,000 events → data/raw/transactions.jsonl

▶  Stage 2/2 — Streaming consumer
   Transformed: 9,987 | Quarantined: 13
   Fraud alerts: 312 high-risk transactions flagged

Pipeline COMPLETE in 3.2s
  Silver rows  : 9,987
  Fraud alerts : 312  (3.12%)
  Gold windows : 847
```

## 🐳 Full Stack with Kafka (Docker)

```bash
# Start Kafka + Zookeeper + Kafka UI
cd docker && docker-compose up -d

# Produce live events to Kafka
python src/producer/transaction_producer.py --mode kafka --rate 50

# Monitor topics at http://localhost:8080
```

---

## 🔍 Fraud Detection Engine

Rule-based scoring feeds an MLflow-managed XGBoost model in production:

| Rule | Weight | Trigger |
|---|---|---|
| High amount (ZAR > 5,000) | 0.30 | Large domestic transactions |
| High-risk category | 0.25 | Gambling, Crypto exchanges |
| Foreign currency | 0.20 | Non-ZAR on domestic account |
| Large ATM withdrawal | 0.15 | ATM > ZAR 3,000 |
| No device ID (Online) | 0.10 | Sessionless online transaction |

**Fraud score ≥ 0.45** → `is_high_risk = True` → routed to fraud alerts Delta table  
**Fraud score 0.25–0.44** → `requires_review = True` → flagged for analyst queue

---

## 📊 Output Tables

| Table | Type | Description |
|---|---|---|
| `silver/transactions` | Delta (MERGE INTO) | Cleansed transactions, upserted by `transaction_id` |
| `fraud_alerts` | Delta (append) | High-risk events for real-time alerting |
| `gold/transaction_summary` | Delta (append) | 1-min window KPIs by category + province |

---

## ⚙️ Azure Deployment

```bash
# 1. Upload Databricks notebook
databricks workspace import pipelines/spark_jobs/03_streaming_job.py \
  /Nedbank/streaming/03_streaming_job

# 2. Configure Event Hubs connection string in notebook widgets
# 3. Set ADLS Gen2 paths for silver/gold/checkpoint
# 4. Attach to always-on Databricks cluster or schedule via Jobs API
```

---

## 🔧 Tech Stack

| Component | Technology |
|---|---|
| Message broker | Apache Kafka / Azure Event Hubs |
| Stream processing | PySpark Structured Streaming 3.5 |
| Storage format | Delta Lake (MERGE INTO, ACID, time-travel) |
| Orchestration | Azure Data Factory / Databricks Jobs |
| Local dev / CI | pandas, pyarrow |
| Testing | pytest (30 unit tests) |
| CI/CD | GitHub Actions |
| Monitoring | Azure Monitor + Application Insights |
