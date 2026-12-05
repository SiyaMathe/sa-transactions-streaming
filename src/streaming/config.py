"""Table and checkpoint locations, plus runtime settings read from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _uri(path: str | Path) -> str:
    """Spark-friendly absolute path (forward slashes, also on Windows)."""
    if "://" in str(path):
        return str(path)
    return Path(path).resolve().as_posix()


@dataclass(frozen=True)
class LakePaths:
    """Delta table and checkpoint layout under one root (local dir or abfss:// URI)."""

    root: str

    def _p(self, *parts: str) -> str:
        return "/".join([_uri(self.root).rstrip("/"), *parts])

    @property
    def silver_transactions(self) -> str:
        return self._p("silver", "transactions")

    @property
    def fraud_alerts(self) -> str:
        return self._p("silver", "fraud_alerts")

    @property
    def gold_summary(self) -> str:
        return self._p("gold", "transaction_summary_1m")

    @property
    def dead_letter(self) -> str:
        return self._p("quarantine", "dead_letter")

    @property
    def accounts(self) -> str:
        return self._p("silver", "accounts")

    @property
    def metrics_log(self) -> str:
        return self._p("_metrics", "streaming_progress.jsonl")

    def checkpoint(self, query_name: str) -> str:
        return self._p("_checkpoints", query_name)


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    transactions_topic: str = os.getenv("TRANSACTIONS_TOPIC", "sa.transactions.raw")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "sa.transactions.dlq")
    cdc_accounts_topic: str = os.getenv("CDC_ACCOUNTS_TOPIC", "cdc.public.accounts")
    max_offsets_per_trigger: int = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "10000"))
    starting_offsets: str = os.getenv("STARTING_OFFSETS", "earliest")
