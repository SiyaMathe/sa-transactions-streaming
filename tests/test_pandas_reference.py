"""
Fast, Spark-free tests of the business rules (pure-Python reference
implementation) and the synthetic producer.
"""

from src.producer.transaction_producer import generate_transaction
from src.reference.pandas_reference import compute_fraud_features, transform_record


# ---------------------------------------------------------------------------
# Producer tests
# ---------------------------------------------------------------------------

class TestTransactionProducer:

    def test_generate_transaction_has_required_fields(self):
        t = generate_transaction()
        required = {"event_id", "transaction_id", "status", "account_id", "amount",
                    "merchant_category", "currency", "event_time", "schema_version"}
        assert required.issubset(set(t.keys()))

    def test_generate_transaction_positive_amount(self):
        for _ in range(50):
            t = generate_transaction()
            assert t["amount"] > 0

    def test_generate_transaction_valid_currency(self):
        t = generate_transaction()
        assert t["currency"] in {"ZAR", "USD", "EUR", "GBP", "AUD"}

    def test_generate_transaction_with_account_id(self):
        t = generate_transaction(account_id="ACC123456")
        assert t["account_id"] == "ACC123456"

    def test_force_fraud_sets_candidate_flag(self):
        t = generate_transaction(force_fraud=True)
        assert t["is_fraud_candidate"] is True

    def test_transaction_id_is_unique(self):
        ids = {generate_transaction()["transaction_id"] for _ in range(100)}
        assert len(ids) == 100


# ---------------------------------------------------------------------------
# Fraud detection tests
# ---------------------------------------------------------------------------

class TestFraudDetection:

    def _base_record(self, **overrides):
        base = {
            "transaction_id":    "TXN001",
            "account_id":        "ACC123456",
            "merchant_category": "Groceries",
            "amount":            250.0,
            "currency":          "ZAR",
            "channel":           "POS",
            "device_id":         "DEV1234",
        }
        return {**base, **overrides}

    def test_clean_record_zero_fraud_score(self):
        record = self._base_record()
        features = compute_fraud_features(record)
        assert features["fraud_score"] == 0.0
        assert features["is_high_risk"] is False
        assert features["requires_review"] is False

    def test_high_amount_zar_flagged(self):
        record = self._base_record(amount=8000.0, currency="ZAR")
        features = compute_fraud_features(record)
        assert features["high_amount_zar"] is True
        assert features["fraud_score"] >= 0.30

    def test_gambling_category_flagged(self):
        record = self._base_record(merchant_category="Gambling")
        features = compute_fraud_features(record)
        assert features["high_risk_category"] is True
        assert features["fraud_score"] >= 0.25

    def test_crypto_category_flagged(self):
        record = self._base_record(merchant_category="Cryptocurrency Exchange")
        features = compute_fraud_features(record)
        assert features["high_risk_category"] is True

    def test_foreign_currency_flagged(self):
        record = self._base_record(currency="USD")
        features = compute_fraud_features(record)
        assert features["foreign_currency"] is True
        assert features["fraud_score"] >= 0.20

    def test_large_atm_withdrawal_flagged(self):
        record = self._base_record(merchant_category="ATM Withdrawal", amount=5000.0)
        features = compute_fraud_features(record)
        assert features["large_atm_withdrawal"] is True

    def test_no_device_id_online_flagged(self):
        record = self._base_record(device_id=None, channel="Online")
        features = compute_fraud_features(record)
        assert features["no_device_id"] is True

    def test_multiple_flags_accumulate_score(self):
        record = self._base_record(
            amount=10000.0, currency="USD",
            merchant_category="Gambling", device_id=None, channel="Online"
        )
        features = compute_fraud_features(record)
        # high_amount_zar only applies to ZAR, so: gambling 0.25 + foreign 0.20 + no device 0.10
        assert features["high_amount_zar"] is False
        assert features["fraud_score"] == 0.55
        assert features["is_high_risk"] is True

    def test_requires_review_threshold(self):
        # Only foreign currency (0.20) + no device (0.10) = 0.30 → requires_review
        record = self._base_record(
            currency="EUR", device_id=None, channel="Online", amount=100.0
        )
        features = compute_fraud_features(record)
        assert features["requires_review"] is True
        assert features["is_high_risk"] is False


# ---------------------------------------------------------------------------
# Transform record tests
# ---------------------------------------------------------------------------

class TestTransformRecord:

    def _raw(self, **overrides):
        base = {
            "transaction_id":    "TXN-001",
            "account_id":        "ACC123456",
            "merchant_name":     "Checkers",
            "merchant_category": "Groceries",
            "amount":            "350.50",
            "currency":          "ZAR",
            "originating_bank":  "ABSA",
            "province":          "Gauteng",
            "channel":           "POS",
            "device_id":         "DEV1234",
            "event_time":        "2024-01-15T10:30:00+00:00",
            "schema_version":    "1.0",
        }
        return {**base, **overrides}

    def test_valid_record_transforms_successfully(self):
        result = transform_record(self._raw())
        assert result is not None
        assert result["transaction_id"] == "TXN-001"
        assert result["amount_zar"] == 350.50

    def test_missing_transaction_id_returns_none(self):
        raw = self._raw()
        del raw["transaction_id"]
        assert transform_record(raw) is None

    def test_missing_account_id_returns_none(self):
        raw = self._raw()
        del raw["account_id"]
        assert transform_record(raw) is None

    def test_negative_amount_returns_none(self):
        assert transform_record(self._raw(amount="-100")) is None

    def test_zero_amount_returns_none(self):
        assert transform_record(self._raw(amount="0")) is None

    def test_invalid_amount_string_returns_none(self):
        assert transform_record(self._raw(amount="not_a_number")) is None

    def test_fraud_features_present_in_output(self):
        result = transform_record(self._raw())
        assert "fraud_score" in result
        assert "is_high_risk" in result
        assert "requires_review" in result

    def test_pipeline_metadata_added(self):
        result = transform_record(self._raw(), pipeline_run_id="test-123")
        assert result["_pipeline_run_id"] == "test-123"
        assert result["_silver_version"] == "1.0"

    def test_high_risk_transaction_flagged(self):
        result = transform_record(self._raw(
            amount="15000", currency="USD",
            merchant_category="Gambling"
        ))
        assert result is not None
        assert result["is_high_risk"] is True
