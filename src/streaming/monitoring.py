"""
Micro-batch monitoring via ``StreamingQueryListener``.

For every completed batch it records rows in, processing rate, batch
duration and, for Kafka sources, consumer lag (offsets behind latest), to the
log and to a JSON Lines file a dashboard or alert can tail. A warning fires
when lag passes a threshold, the usual first sign a job is falling behind.
"""

from __future__ import annotations

import json
import logging
import threading
from pathlib import Path
from typing import Optional

from pyspark.sql.streaming import StreamingQueryListener

logger = logging.getLogger("streaming.monitor")


def _lag(sources) -> Optional[int]:
    """Max ``offsetsBehindLatest`` across Kafka sources, if any reported it."""
    lags = []
    for s in sources or []:
        metrics = getattr(s, "metrics", None) or {}
        if "maxOffsetsBehindLatest" in metrics:
            try:
                lags.append(int(float(metrics["maxOffsetsBehindLatest"])))
            except (TypeError, ValueError):
                pass
    return max(lags) if lags else None


class BatchMetricsListener(StreamingQueryListener):
    def __init__(self, metrics_path: Optional[str] = None, lag_warning_threshold: int = 50_000):
        super().__init__()
        self.metrics_path = metrics_path
        self.lag_warning_threshold = lag_warning_threshold
        self.records: list[dict] = []
        self.terminated: set[str] = set()
        self._lock = threading.Lock()
        if metrics_path and "://" not in metrics_path:
            Path(metrics_path).parent.mkdir(parents=True, exist_ok=True)

    def onQueryStarted(self, event) -> None:
        logger.info("query started: %s (%s)", event.name, event.id)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        record = {
            "query": p.name,
            "query_id": str(p.id),
            "run_id": str(p.runId),
            "batch_id": p.batchId,
            "timestamp": p.timestamp,
            "input_rows": p.numInputRows,
            "input_rows_per_sec": round(p.inputRowsPerSecond or 0.0, 1),
            "processed_rows_per_sec": round(p.processedRowsPerSecond or 0.0, 1),
            "batch_duration_ms": (p.durationMs or {}).get("triggerExecution"),
            "kafka_max_offsets_behind": _lag(p.sources),
        }
        with self._lock:
            self.records.append(record)
            if self.metrics_path and "://" not in self.metrics_path:
                with open(self.metrics_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(record) + "\n")

        lag = record["kafka_max_offsets_behind"]
        logger.info(
            "[%s] batch=%s rows=%s duration=%sms rate=%s/s lag=%s",
            record["query"], record["batch_id"], record["input_rows"],
            record["batch_duration_ms"], record["processed_rows_per_sec"], lag,
        )
        if lag is not None and lag > self.lag_warning_threshold:
            logger.warning("[%s] consumer lag %s exceeds %s", record["query"], lag, self.lag_warning_threshold)

    def onQueryIdle(self, event) -> None:  # Spark 3.5+
        pass

    def onQueryTerminated(self, event) -> None:
        with self._lock:
            self.terminated.add(str(event.id))
        if event.exception:
            logger.error("query %s failed: %s", event.id, event.exception)
        else:
            logger.info("query terminated: %s", event.id)

    def wait_for_terminations(self, query_ids, timeout: float = 15.0) -> bool:
        """
        Listener events arrive asynchronously over py4j. Before stopping Spark,
        wait until every query's termination event has been delivered, so the
        last batch's metrics are recorded and nothing calls back into a closed gateway.
        """
        import time

        wanted = {str(q) for q in query_ids}
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if wanted <= self.terminated:
                    return True
            time.sleep(0.2)
        return False
