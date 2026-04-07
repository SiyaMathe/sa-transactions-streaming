"""
Nedbank Streaming Pipeline — Local Runner
==========================================
Runs the full pipeline locally without Kafka or Spark:
  1. Generate synthetic transaction events
  2. Process through fraud detection & Silver transformation
  3. Build Gold window aggregations
  4. Print summary report

Usage:
    python run_pipeline.py
    python run_pipeline.py --events 50000 --output data/output
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)
sys.path.insert(0, str(Path(__file__).parent))

from src.producer.transaction_producer import produce_batch_to_file
from src.consumer.streaming_consumer import run_local_pipeline


def run(event_count: int, output_dir: str):
    run_id = f"local-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
    raw_path = "data/raw/transactions.jsonl"
    start = time.time()

    logger.info("=" * 60)
    logger.info("  Nedbank Real-Time Transaction Pipeline")
    logger.info(f"  Run ID  : {run_id}")
    logger.info(f"  Events  : {event_count:,}")
    logger.info("=" * 60)

    logger.info("\n▶  Stage 1/2 — Generating synthetic transactions")
    produce_batch_to_file(raw_path, count=event_count)

    logger.info("\n▶  Stage 2/2 — Streaming consumer (fraud detection + Delta MERGE)")
    result = run_local_pipeline(
        input_path=raw_path,
        output_dir=output_dir,
        pipeline_run_id=run_id,
    )

    elapsed = time.time() - start
    result["elapsed_seconds"] = round(elapsed, 2)
    result["run_id"] = run_id

    # Write run log
    log_path = f"{output_dir}/logs/{run_id}.json"
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "w") as f:
        json.dump(result, f, indent=2, default=str)

    logger.info("\n" + "=" * 60)
    logger.info(f"  Pipeline COMPLETE in {elapsed:.1f}s")
    logger.info(f"  Input events   : {result['input_events']:,}")
    logger.info(f"  Silver rows    : {result['silver_rows']:,}")
    logger.info(f"  Fraud alerts   : {result['fraud_alerts']:,} ({result['fraud_rate_pct']}%)")
    logger.info(f"  Gold windows   : {result['gold_windows']:,}")
    logger.info(f"  Quarantined    : {result['quarantined']:,}")
    logger.info(f"  Log            : {log_path}")
    logger.info("=" * 60)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=10000)
    parser.add_argument("--output", default="data/output")
    args = parser.parse_args()
    result = run(args.events, args.output)
    sys.exit(0 if result["status"] == "SUCCESS" else 1)
