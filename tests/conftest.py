import json
import os
import socket
from datetime import datetime, timezone

import pytest

from src.streaming.config import LakePaths


@pytest.fixture(scope="session")
def spark():
    from src.streaming.spark import build_spark

    session = build_spark("tests", shuffle_partitions=2)
    yield session
    session.stop()


@pytest.fixture
def lake(spark, tmp_path):
    from src.streaming.tables import ensure_tables

    paths = LakePaths(str(tmp_path / "lake"))
    ensure_tables(spark, paths)
    return paths


def kafka_rows(spark, messages, topic="sa.transactions.raw", partition=0, start_offset=0):
    """Build a static Kafka-shaped DataFrame from (key, value) pairs or dicts."""
    import pandas as pd

    from src.streaming.schemas import KAFKA_RECORD_SCHEMA

    rows = []
    for i, m in enumerate(messages):
        key, value = m if isinstance(m, tuple) else (m.get("account_id"), json.dumps(m))
        rows.append((key, value, topic, partition, start_offset + i, datetime.now(timezone.utc)))
    pdf = pd.DataFrame(rows, columns=KAFKA_RECORD_SCHEMA.fieldNames())
    # Arrow path: a local relation, no Python worker processes (slow to spawn on Windows)
    return spark.createDataFrame(pdf, KAFKA_RECORD_SCHEMA)


def table(spark, path, order_by):
    """Delta table as a sorted list of dicts, for exact before/after comparisons."""
    return [r.asDict() for r in spark.read.format("delta").load(path).orderBy(*order_by).collect()]


def broker_reachable(bootstrap: str) -> bool:
    host, port = bootstrap.split(",")[0].rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=2):
            return True
    except OSError:
        return False


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Locally, integration tests skip when the compose stack isn't running.
# CI sets REQUIRE_INTEGRATION=1 so a broken stack fails instead of skipping.
REQUIRE_INTEGRATION = os.getenv("REQUIRE_INTEGRATION") == "1"
