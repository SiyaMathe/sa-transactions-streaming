"""Schemas for the wire format, the Debezium envelope and every Delta table."""

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# What a Kafka source row looks like once key/value are cast to strings.
# The file source used for broker-less runs reads this exact shape.
KAFKA_RECORD_SCHEMA = StructType([
    StructField("key", StringType()),
    StructField("value", StringType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("timestamp", TimestampType()),
])

CORRUPT_COL = "_corrupt_record"

# Transaction event payload (producer schema_version 2.0). Parsed PERMISSIVE so
# unparseable JSON lands in _corrupt_record instead of silently becoming nulls.
TRANSACTION_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("status", StringType()),
    StructField("account_id", StringType()),
    StructField("merchant_name", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("originating_bank", StringType()),
    StructField("province", StringType()),
    StructField("channel", StringType()),
    StructField("device_id", StringType()),
    StructField("is_fraud_candidate", BooleanType()),
    StructField("event_time", StringType()),
    StructField("schema_version", StringType()),
    StructField(CORRUPT_COL, StringType()),
])

SILVER_TRANSACTIONS_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("event_id", StringType(), False),
    StructField("status", StringType()),
    StructField("account_id", StringType(), False),
    StructField("merchant_name", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("originating_bank", StringType()),
    StructField("province", StringType()),
    StructField("channel", StringType()),
    StructField("device_id", StringType()),
    StructField("flag_high_amount_zar", BooleanType()),
    StructField("flag_high_risk_category", BooleanType()),
    StructField("flag_foreign_currency", BooleanType()),
    StructField("flag_large_atm_withdrawal", BooleanType()),
    StructField("flag_no_device_id", BooleanType()),
    StructField("fraud_score", DoubleType()),
    StructField("is_high_risk", BooleanType()),
    StructField("requires_review", BooleanType()),
    StructField("event_ts", TimestampType(), False),
    StructField("event_date", DateType()),
    StructField("kafka_topic", StringType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("_ingested_at", TimestampType()),
])

FRAUD_ALERTS_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType()),
    StructField("merchant_name", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("channel", StringType()),
    StructField("fraud_score", DoubleType()),
    StructField("event_ts", TimestampType()),
    StructField("alert_generated_at", TimestampType()),
])

DEAD_LETTER_SCHEMA = StructType([
    StructField("source_topic", StringType(), False),
    StructField("source_partition", IntegerType(), False),
    StructField("source_offset", LongType(), False),
    StructField("kafka_key", StringType()),
    StructField("raw_value", StringType()),
    StructField("error_reason", StringType(), False),
    StructField("kafka_timestamp", TimestampType()),
    StructField("dead_lettered_at", TimestampType()),
])

GOLD_SUMMARY_SCHEMA = StructType([
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("merchant_category", StringType()),
    StructField("province", StringType()),
    StructField("currency", StringType()),
    StructField("transaction_count", LongType()),
    StructField("total_amount", DoubleType()),
    StructField("avg_amount", DoubleType()),
    StructField("high_risk_count", LongType()),
    StructField("high_risk_rate", DoubleType()),
    StructField("approx_unique_accounts", LongType()),
])

# ---------------------------------------------------------------------------
# Debezium (Postgres connector, JsonConverter with schemas.enable=false)
# ---------------------------------------------------------------------------
ACCOUNT_ROW_SCHEMA = StructType([
    StructField("account_id", StringType()),
    StructField("customer_name", StringType()),
    StructField("province", StringType()),
    StructField("risk_tier", StringType()),
    StructField("credit_limit_zar", DoubleType()),
    StructField("status", StringType()),
    StructField("updated_at", StringType()),
])

DEBEZIUM_ENVELOPE_SCHEMA = StructType([
    StructField("before", ACCOUNT_ROW_SCHEMA),
    StructField("after", ACCOUNT_ROW_SCHEMA),
    StructField("source", StructType([
        StructField("lsn", LongType()),
        StructField("txId", LongType()),
        StructField("ts_ms", LongType()),
        StructField("snapshot", StringType()),
        StructField("table", StringType()),
    ])),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField(CORRUPT_COL, StringType()),
])

SILVER_ACCOUNTS_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_name", StringType()),
    StructField("province", StringType()),
    StructField("risk_tier", StringType()),
    StructField("credit_limit_zar", DoubleType()),
    StructField("status", StringType()),
    StructField("updated_at", TimestampType()),
    StructField("_is_deleted", BooleanType(), False),
    StructField("_cdc_op", StringType()),
    StructField("_source_lsn", LongType(), False),
    StructField("_source_ts", TimestampType()),
    StructField("_kafka_offset", LongType()),
    StructField("_ingested_at", TimestampType()),
])
