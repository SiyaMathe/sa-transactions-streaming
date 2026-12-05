"""
Stream sources. Both return the same Kafka-shaped columns, so everything
downstream runs unchanged against a real broker or a landing directory.
"""

from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.streaming.config import KafkaSettings
from src.streaming.schemas import KAFKA_RECORD_SCHEMA


def kafka_source(
    spark: SparkSession, settings: KafkaSettings, topic: str, extra_options: Optional[dict] = None
) -> DataFrame:
    """``extra_options`` carries auth, e.g. SASL_SSL for Azure Event Hubs' Kafka endpoint."""
    return (
        spark.readStream.format("kafka")
        .options(**(extra_options or {}))
        .option("kafka.bootstrap.servers", settings.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        # Fail loudly if retention deleted offsets we haven't read: silent gaps
        # are worse than a stopped job for a ledger-style table.
        .option("failOnDataLoss", "true")
        .load()
        .select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            "topic", "partition", "offset", "timestamp",
        )
    )


def landing_source(spark: SparkSession, path: str, max_files_per_trigger: int = 1) -> DataFrame:
    """JSON Lines files in Kafka's record shape (see ``write_kafka_shaped_files``)."""
    return (
        spark.readStream.schema(KAFKA_RECORD_SCHEMA)
        .option("maxFilesPerTrigger", max_files_per_trigger)
        .json(path)
    )
