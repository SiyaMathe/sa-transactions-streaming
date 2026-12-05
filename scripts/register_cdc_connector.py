"""
Register (or update) the Debezium Postgres connector and wait until it runs.

    python scripts/register_cdc_connector.py [--connect-url http://localhost:8083]

PUT /connectors/<name>/config is idempotent, so this is safe to re-run.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import requests

CONFIG = Path(__file__).resolve().parent.parent / "docker" / "debezium" / "accounts-connector.json"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--connect-url", default="http://localhost:8083")
    parser.add_argument("--name", default="accounts-cdc")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()

    config = json.loads(CONFIG.read_text())
    deadline = time.time() + args.timeout
    while True:
        try:
            r = requests.put(f"{args.connect_url}/connectors/{args.name}/config", json=config, timeout=10)
            r.raise_for_status()
            break
        except requests.RequestException as exc:
            if time.time() > deadline:
                print(f"Kafka Connect not reachable: {exc}", file=sys.stderr)
                return 1
            time.sleep(2)

    while time.time() < deadline:
        status = requests.get(f"{args.connect_url}/connectors/{args.name}/status", timeout=10).json()
        states = [status.get("connector", {}).get("state")] + [t.get("state") for t in status.get("tasks", [])]
        if len(states) > 1 and all(s == "RUNNING" for s in states):
            print(f"connector '{args.name}' RUNNING")
            return 0
        if "FAILED" in states:
            print(json.dumps(status, indent=2), file=sys.stderr)
            return 1
        time.sleep(2)
    print(f"connector '{args.name}' not RUNNING after {args.timeout}s", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
