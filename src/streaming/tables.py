"""
Create every Delta table up front.

The old job created Silver lazily with ``mode("overwrite")`` on the first
micro-batch, which races with concurrent writers and can wipe the table if
the "first batch" branch is ever re-entered. Explicit DDL removes that path.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from src.streaming.config import LakePaths
from src.streaming.schemas import (
    DEAD_LETTER_SCHEMA,
    FRAUD_ALERTS_SCHEMA,
    GOLD_SUMMARY_SCHEMA,
    SILVER_ACCOUNTS_SCHEMA,
    SILVER_TRANSACTIONS_SCHEMA,
)


def _create(spark: SparkSession, path: str, schema: StructType, comment: str, cdf: bool = False) -> None:
    builder = DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).comment(comment)
    if cdf:
        builder = builder.property("delta.enableChangeDataFeed", "true")
    builder.execute()


def ensure_tables(spark: SparkSession, paths: LakePaths) -> None:
    _create(spark, paths.silver_transactions, SILVER_TRANSACTIONS_SCHEMA,
            "Latest state per transaction_id, upserted by MERGE", cdf=True)
    _create(spark, paths.fraud_alerts, FRAUD_ALERTS_SCHEMA,
            "One alert per high-risk transaction (insert-only MERGE)")
    _create(spark, paths.dead_letter, DEAD_LETTER_SCHEMA,
            "Messages that failed validation, keyed by source topic/partition/offset")
    _create(spark, paths.gold_summary, GOLD_SUMMARY_SCHEMA,
            "Finalised 1-minute windows (append after watermark)")
    _create(spark, paths.accounts, SILVER_ACCOUNTS_SCHEMA,
            "Accounts mirrored from Postgres via Debezium CDC (soft deletes)", cdf=True)
