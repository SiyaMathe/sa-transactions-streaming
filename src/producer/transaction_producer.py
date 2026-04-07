"""
Transaction Event Producer
==========================
Simulates a real-time financial transaction stream for a South African
retail bank — publishes events to a Kafka topic.

In production (Nedbank / Mercedes-Benz pattern) this producer is replaced by:
  - Azure Event Hubs (Kafka-compatible protocol)
  - IBM MQ / IBM InfoSphere Data Replication
  - Core banking system CDC feeds

Locally it generates synthetic transactions so the pipeline can be
demonstrated without any external dependencies beyond Docker.

Usage:
    python src/producer/transaction_producer.py
    python src/producer/transaction_producer.py --rate 50 --topic transactions
"""

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# SA-realistic data pools
# ---------------------------------------------------------------------------
MERCHANT_CATEGORIES = [
    "Groceries", "Fuel", "Restaurant", "Online Shopping", "ATM Withdrawal",
    "Medical", "Clothing", "Electronics", "Travel", "Insurance", "Utilities",
    "Education", "Entertainment", "Gambling", "Cryptocurrency Exchange",
]
MERCHANTS = {
    "Groceries":      ["Checkers", "Pick n Pay", "Woolworths Food", "Shoprite", "SPAR"],
    "Fuel":           ["Engen", "Shell", "BP", "Caltex", "Total"],
    "Restaurant":     ["Nando's", "Steers", "KFC", "McDonald's", "Ocean Basket"],
    "Online Shopping":["Takealot", "Amazon SA", "Superbalist", "Bidorbuy", "Wantitall"],
    "ATM Withdrawal": ["ABSA ATM", "FNB ATM", "Standard Bank ATM", "Nedbank ATM"],
    "Medical":        ["Dis-Chem", "Clicks", "Netcare", "Mediclinic", "Life Healthcare"],
    "Clothing":       ["H&M", "Zara", "Mr Price", "Truworths", "Edgars"],
    "Electronics":    ["iStore", "Samsung", "Incredible Connection", "HiFi Corp", "Makro"],
    "Travel":         ["FlySafair", "Airlink", "Uber", "Bolt", "Avis"],
    "Insurance":      ["Old Mutual", "Discovery", "Sanlam", "Momentum", "Liberty"],
    "Utilities":      ["Eskom", "City of Cape Town", "Joburg Water", "Telkom", "Vodacom"],
    "Education":      ["UNISA", "Varsity College", "GetSmarter", "Udemy", "Coursera"],
    "Entertainment":  ["Ster-Kinekor", "Nu Metro", "Showmax", "Netflix", "DStv"],
    "Gambling":       ["Sun City", "GrandWest", "Hollywoodbets", "Betway", "Supabets"],
    "Cryptocurrency Exchange": ["Luno", "VALR", "AltCoinTrader", "Binance", "Coinbase"],
}
BANKS = ["ABSA", "FNB", "Standard Bank", "Nedbank", "Capitec", "African Bank", "Investec"]
PROVINCES = ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo"]
CURRENCIES = ["ZAR"] * 95 + ["USD", "EUR", "GBP", "AUD"]  # 95% ZAR


def _fraud_amount(category: str) -> float:
    """Generate anomalously high amount for fraud simulation."""
    base = {
        "ATM Withdrawal": random.uniform(5000, 20000),
        "Online Shopping": random.uniform(8000, 50000),
        "Cryptocurrency Exchange": random.uniform(20000, 200000),
        "Gambling": random.uniform(5000, 30000),
    }.get(category, random.uniform(3000, 25000))
    return round(base, 2)


def generate_transaction(account_id: Optional[str] = None, force_fraud: bool = False) -> dict:
    """
    Generate a single synthetic financial transaction event.

    Fraud injection rate: ~2% of transactions have anomalous patterns:
      - Unusually high amounts
      - High-risk merchant categories
      - Rapid succession (velocity — handled by consumer)
      - Foreign currency on domestic accounts
    """
    category = random.choice(MERCHANT_CATEGORIES)
    is_fraud_candidate = force_fraud or (random.random() < 0.02)

    if is_fraud_candidate:
        amount = _fraud_amount(category)
        currency = random.choice(["USD", "EUR", "GBP"]) if random.random() < 0.4 else "ZAR"
    else:
        # Realistic SA transaction amounts (log-normal)
        amount = round(random.lognormvariate(5.5, 1.0), 2)
        amount = max(1.0, min(amount, 2500.0))
        currency = "ZAR"

    merchant_list = MERCHANTS.get(category, ["Unknown Merchant"])
    event_time = datetime.now(timezone.utc)

    return {
        "transaction_id":    str(uuid.uuid4()),
        "account_id":        account_id or f"ACC{random.randint(100000, 999999)}",
        "merchant_name":     random.choice(merchant_list),
        "merchant_category": category,
        "amount":            amount,
        "currency":          currency,
        "originating_bank":  random.choice(BANKS),
        "province":          random.choice(PROVINCES),
        "channel":           random.choice(["POS", "Online", "ATM", "Mobile App", "Branch"]),
        "device_id":         f"DEV{random.randint(1000, 9999)}" if random.random() > 0.3 else None,
        "is_fraud_candidate": is_fraud_candidate,   # Ground truth label for ML evaluation
        "event_time":        event_time.isoformat(),
        "kafka_ingestion_time": event_time.isoformat(),
        "schema_version":    "1.0",
    }


def produce_to_kafka(topic: str, bootstrap_servers: str, rate_per_second: int):
    """Publish transaction events to Kafka topic."""
    try:
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable
    except ImportError:
        logger.error("kafka-python not installed. Run: pip install kafka-python")
        return

    logger.info(f"Connecting to Kafka at {bootstrap_servers} → topic '{topic}'")
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",                  # Wait for all replicas
            retries=3,
            linger_ms=5,                 # Small batching for throughput
            compression_type="gzip",
        )
    except Exception as e:
        logger.error(f"Failed to connect to Kafka: {e}")
        return

    interval = 1.0 / rate_per_second
    sent = 0
    logger.info(f"Producing {rate_per_second} events/second to topic '{topic}'")

    try:
        while True:
            event = generate_transaction()
            producer.send(
                topic,
                key=event["account_id"],   # Partition by account for ordering
                value=event,
            )
            sent += 1
            if sent % 100 == 0:
                logger.info(f"Sent {sent} events | Last: {event['transaction_id'][:8]}... "
                            f"ZAR {event['amount']:,.2f} @ {event['merchant_name']}")
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info(f"Producer stopped. Total events sent: {sent}")
    finally:
        producer.flush()
        producer.close()


def produce_batch_to_file(output_path: str, count: int = 10000):
    """
    Write a batch of synthetic transactions to JSON Lines file.
    Used for local testing without Kafka.
    """
    import os
    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    logger.info(f"Generating {count} synthetic transactions → {output_path}")
    # Inject fraud accounts (simulate velocity attacks)
    fraud_accounts = [f"ACC{random.randint(100000, 999999)}" for _ in range(5)]

    with open(output_path, "w") as f:
        for i in range(count):
            use_fraud_account = random.random() < 0.03
            account = random.choice(fraud_accounts) if use_fraud_account else None
            event = generate_transaction(account_id=account, force_fraud=use_fraud_account and random.random() < 0.5)
            f.write(json.dumps(event) + "\n")
            if (i + 1) % 1000 == 0:
                logger.info(f"  Generated {i+1}/{count} events")

    logger.info(f"Done. Wrote {count} events to {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SA Financial Transaction Producer")
    parser.add_argument("--mode", choices=["kafka", "file"], default="file")
    parser.add_argument("--topic", default="sa.transactions.raw")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=int, default=10, help="Events per second (Kafka mode)")
    parser.add_argument("--output", default="data/raw/transactions.jsonl", help="Output file (file mode)")
    parser.add_argument("--count", type=int, default=10000, help="Events to generate (file mode)")
    args = parser.parse_args()

    if args.mode == "kafka":
        produce_to_kafka(args.topic, args.bootstrap_servers, args.rate)
    else:
        produce_batch_to_file(args.output, args.count)
