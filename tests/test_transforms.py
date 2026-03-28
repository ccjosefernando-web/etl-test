"""
test_transforms.py
Tests unitarios para transforms.py y api_client.py.
Corre con: pytest tests/ -v
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.api_client import fetch_orders_from_file, get_orders
from src.transforms import (
    deduplicate_orders,
    filter_since,
    normalize_orders,
    validate_orders,
    enrich_with_users,
)


# ══════════════════════════════════════════════════════════════════════════════
# Fixtures
# ══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def sample_raw_orders():
    """Órdenes válidas representativas."""
    return [
        {
            "order_id": "o_1001",
            "user_id": "u_1",
            "amount": 125.50,
            "currency": "USD",
            "created_at": "2025-08-20T15:23:10Z",
            "items": [{"sku": "p_1", "qty": 2, "price": 60.0}],
            "metadata": {"source": "api", "promo": None},
        },
        {
            "order_id": "o_1002",
            "user_id": "u_2",
            "amount": 200.00,
            "currency": "USD",
            "created_at": "2025-08-21T09:10:00Z",
            "items": [{"sku": "p_3", "qty": 4, "price": 50.0}],
            "metadata": {"source": "web", "promo": "SUMMER10"},
        },
    ]


@pytest.fixture
def raw_orders_with_issues(sample_raw_orders):
    """Incluye duplicado, created_at nulo e items vacíos."""
    return sample_raw_orders + [
        # Duplicado exacto de o_1001
        {
            "order_id": "o_1001",
            "user_id": "u_1",
            "amount": 125.50,
            "currency": "USD",
            "created_at": "2025-08-20T15:23:10Z",
            "items": [{"sku": "p_1", "qty": 2, "price": 60.0}],
            "metadata": {"source": "api", "promo": None},
        },
        # Sin created_at → debe descartarse
        {
            "order_id": "o_1006",
            "user_id": "u_5",
            "amount": 99.99,
            "currency": "USD",
            "created_at": None,
            "items": [{"sku": "p_4", "qty": 1, "price": 99.99}],
            "metadata": None,
        },
        # Items vacíos → debe aceptarse con items_count=0
        {
            "order_id": "o_1007",
            "user_id": "u_2",
            "amount": 50.00,
            "currency": "USD",
            "created_at": "2025-08-23T10:00:00Z",
            "items": [],
            "metadata": {"source": "web", "promo": None},
        },
    ]


@pytest.fixture
def sample_users():
    return pd.DataFrame(
        {
            "user_id": ["u_1", "u_2", "u_3"],
            "email": ["alice@example.com", "bob@example.com", "carol@example.com"],
            "created_at": pd.to_datetime(["2024-01-15", "2024-03-22", "2024-05-10"]),
            "country": ["US", "CO", "MX"],
        }
    )


# ══════════════════════════════════════════════════════════════════════════════
# normalize_orders
# ══════════════════════════════════════════════════════════════════════════════

class TestNormalizeOrders:
    def test_returns_dataframe(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        assert isinstance(df, pd.DataFrame)

    def test_correct_row_count_valid_input(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        assert len(df) == 2

    def test_discards_null_created_at(self, raw_orders_with_issues):
        df = normalize_orders(raw_orders_with_issues)
        assert "o_1006" not in df["order_id"].values

    def test_accepts_empty_items_with_zero_total(self, raw_orders_with_issues):
        df = normalize_orders(raw_orders_with_issues)
        row = df[df["order_id"] == "o_1007"]
        assert not row.empty
        assert row.iloc[0]["items_count"] == 0
        assert row.iloc[0]["items_total"] == 0.0

    def test_items_total_calculated_correctly(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        # o_1001: 2 * 60.0 = 120.0
        row = df[df["order_id"] == "o_1001"].iloc[0]
        assert row["items_total"] == pytest.approx(120.0)

    def test_null_metadata_handled(self):
        raw = [
            {
                "order_id": "o_9999",
                "user_id": "u_1",
                "amount": 10.0,
                "currency": "USD",
                "created_at": "2025-08-20T10:00:00Z",
                "items": [],
                "metadata": None,
            }
        ]
        df = normalize_orders(raw)
        assert df.iloc[0]["promo"] is None
        assert df.iloc[0]["source"] is None

    def test_created_date_column_added(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        assert "created_date" in df.columns

    def test_empty_input_returns_empty_dataframe(self):
        df = normalize_orders([])
        assert df.empty

    def test_item_missing_price_defaults_to_zero(self):
        raw = [
            {
                "order_id": "o_8888",
                "user_id": "u_1",
                "amount": 50.0,
                "currency": "USD",
                "created_at": "2025-08-20T10:00:00Z",
                "items": [{"sku": "p_1", "qty": 2}],  # sin price
                "metadata": None,
            }
        ]
        df = normalize_orders(raw)
        assert df.iloc[0]["items_total"] == pytest.approx(0.0)


# ══════════════════════════════════════════════════════════════════════════════
# deduplicate_orders
# ══════════════════════════════════════════════════════════════════════════════

class TestDeduplicateOrders:
    def test_removes_duplicate_order_id(self, raw_orders_with_issues):
        df = normalize_orders(raw_orders_with_issues)
        deduped = deduplicate_orders(df)
        assert deduped["order_id"].duplicated().sum() == 0

    def test_keeps_most_recent_on_duplicate(self):
        raw = [
            {
                "order_id": "o_dup",
                "user_id": "u_1",
                "amount": 10.0,
                "currency": "USD",
                "created_at": "2025-08-20T08:00:00Z",
                "items": [],
                "metadata": None,
            },
            {
                "order_id": "o_dup",
                "user_id": "u_1",
                "amount": 99.0,  # versión más nueva con amount diferente
                "currency": "USD",
                "created_at": "2025-08-20T12:00:00Z",
                "items": [],
                "metadata": None,
            },
        ]
        df = normalize_orders(raw)
        deduped = deduplicate_orders(df)
        assert len(deduped) == 1
        assert deduped.iloc[0]["amount"] == pytest.approx(99.0)

    def test_idempotent(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        once = deduplicate_orders(df)
        twice = deduplicate_orders(once)
        assert len(once) == len(twice)


# ══════════════════════════════════════════════════════════════════════════════
# filter_since
# ══════════════════════════════════════════════════════════════════════════════

class TestFilterSince:
    def test_filters_by_date(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        filtered = filter_since(df, "2025-08-21")
        assert all(df_row >= pd.Timestamp("2025-08-21", tz="UTC") for df_row in filtered["created_at"])

    def test_none_returns_all(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        filtered = filter_since(df, None)
        assert len(filtered) == len(df)

    def test_future_date_returns_empty(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        filtered = filter_since(df, "2030-01-01")
        assert filtered.empty


# ══════════════════════════════════════════════════════════════════════════════
# validate_orders
# ══════════════════════════════════════════════════════════════════════════════

class TestValidateOrders:
    def test_removes_negative_amount(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        df.loc[0, "amount"] = -5.0
        validated = validate_orders(df)
        assert len(validated) == len(df) - 1

    def test_removes_null_order_id(self, sample_raw_orders):
        df = normalize_orders(sample_raw_orders)
        df.loc[0, "order_id"] = None
        validated = validate_orders(df)
        assert len(validated) == len(df) - 1


# ══════════════════════════════════════════════════════════════════════════════
# enrich_with_users
# ══════════════════════════════════════════════════════════════════════════════

class TestEnrichWithUsers:
    def test_adds_email_column(self, sample_raw_orders, sample_users):
        df = normalize_orders(sample_raw_orders)
        enriched = enrich_with_users(df, sample_users)
        assert "email" in enriched.columns

    def test_unknown_user_gets_nan(self, sample_users):
        raw = [
            {
                "order_id": "o_unknown",
                "user_id": "u_999",  # no existe en users
                "amount": 10.0,
                "currency": "USD",
                "created_at": "2025-08-20T10:00:00Z",
                "items": [],
                "metadata": None,
            }
        ]
        df = normalize_orders(raw)
        enriched = enrich_with_users(df, sample_users)
        assert pd.isna(enriched.iloc[0]["email"])


# ══════════════════════════════════════════════════════════════════════════════
# api_client — mock de requests
# ══════════════════════════════════════════════════════════════════════════════

class TestApiClient:
    def test_fetch_from_file(self, tmp_path):
        """Verifica que fetch_orders_from_file lee el JSON correctamente."""
        orders = [{"order_id": "o_test", "amount": 10.0}]
        file = tmp_path / "orders.json"
        file.write_text(json.dumps(orders))
        result = fetch_orders_from_file(file)
        assert result == orders

    def test_get_orders_uses_fallback_when_no_url(self, tmp_path):
        """Sin api_url, get_orders usa el archivo local."""
        orders = [{"order_id": "o_file", "amount": 5.0}]
        file = tmp_path / "orders.json"
        file.write_text(json.dumps(orders))
        result = get_orders(api_url=None, fallback_path=file)
        assert result[0]["order_id"] == "o_file"

    def test_get_orders_calls_api_when_url_provided(self):
        """Con api_url, se hace GET a la URL."""
        mock_response = MagicMock()
        mock_response.json.return_value = [{"order_id": "o_api"}]
        mock_response.raise_for_status = MagicMock()

        with patch("src.api_client.requests.get", return_value=mock_response) as mock_get:
            result = get_orders(api_url="http://fake-api/orders")
            mock_get.assert_called_once()
            assert result[0]["order_id"] == "o_api"

    def test_get_orders_falls_back_on_api_error(self, tmp_path):
        """Si la API falla, se usa el fallback sin lanzar excepción."""
        orders = [{"order_id": "o_fallback"}]
        file = tmp_path / "orders.json"
        file.write_text(json.dumps(orders))

        with patch("src.api_client.requests.get", side_effect=Exception("connection error")):
            result = get_orders(api_url="http://fake-api/orders", fallback_path=file)
            assert result[0]["order_id"] == "o_fallback"