"""
Gold: 1-minute tumbling windows per category, province and currency.

Three fixes over the original notebook:
  * ``countDistinct`` is not supported in a streaming aggregation, so the
    query failed at start. ``approx_count_distinct`` (HyperLogLog++) is.
  * Append output needs a watermark: a window is written once, when the
    watermark passes its end, and is final after that.
  * Redelivered messages are dropped by ``event_id`` before counting
    (``dropDuplicatesWithinWatermark``, Spark 3.5), so a producer retry does
    not inflate the counts.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.streaming.schemas import GOLD_SUMMARY_SCHEMA
from src.streaming.transforms import parse_transactions, to_silver

WATERMARK_DELAY = "2 minutes"
WINDOW = "1 minute"


def gold_window_summary(raw: DataFrame, watermark: str = WATERMARK_DELAY, window: str = WINDOW) -> DataFrame:
    """Kafka-shaped stream -> finalised windows (one row per window x dims)."""
    new_txns = (
        to_silver(parse_transactions(raw))
        .filter(F.col("status") == "AUTHORISED")   # count each purchase once, not each lifecycle step
        .withWatermark("event_ts", watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    return (
        new_txns.groupBy(F.window("event_ts", window), "merchant_category", "province", "currency")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
            F.sum(F.col("is_high_risk").cast("long")).alias("high_risk_count"),
            F.round(F.avg(F.col("is_high_risk").cast("double")), 4).alias("high_risk_rate"),
            F.approx_count_distinct("account_id").alias("approx_unique_accounts"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .select([f.name for f in GOLD_SUMMARY_SCHEMA])
    )
