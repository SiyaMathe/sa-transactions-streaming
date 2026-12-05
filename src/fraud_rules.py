"""
Rule-based fraud scoring: the single source of truth for weights and thresholds.

Both implementations read from here:
  * ``src.reference.pandas_reference``: plain-Python, row-at-a-time (fast unit tests)
  * ``src.streaming.transforms``: PySpark column expressions (the real pipeline)

``tests/test_spark_transforms.py`` asserts the two produce identical scores.
"""

HIGH_RISK_CATEGORIES = ("Gambling", "Cryptocurrency Exchange")

HIGH_AMOUNT_ZAR_THRESHOLD = 5000.0
LARGE_ATM_THRESHOLD = 3000.0

FRAUD_SCORE_WEIGHTS = {
    "high_amount_zar": 0.30,
    "high_risk_category": 0.25,
    "foreign_currency": 0.20,
    "large_atm_withdrawal": 0.15,
    "no_device_id": 0.10,
}

HIGH_RISK_THRESHOLD = 0.45
REVIEW_THRESHOLD = 0.25
