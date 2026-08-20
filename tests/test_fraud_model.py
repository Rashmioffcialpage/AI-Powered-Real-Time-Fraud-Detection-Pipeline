"""Unit tests for the fraud classifier, using an in-memory labeled
transaction frame (with the window-function-derived velocity columns
already attached, exactly as the training SQL query would produce) so no
Postgres instance is required.

Run with:
    pip install -r services/fraud-scorer/requirements.txt pytest
    PYTHONPATH=services/fraud-scorer pytest tests/
"""

import random
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "services" / "fraud-scorer"))

from app.model import build_model, heuristic_score  # noqa: E402


def _synthetic_transactions(n_legit: int = 300, n_fraud: int = 60, seed: int = 7) -> pd.DataFrame:
    rng = random.Random(seed)
    rows = []
    base_time = pd.Timestamp("2026-01-01", tz="UTC")

    for i in range(n_legit):
        rows.append(
            {
                "transaction_id": f"legit-{i}",
                "user_id": f"user-{i % 40}",
                "card_id": f"card-{i % 40}",
                "amount": rng.uniform(5, 150),
                "merchant_category": rng.choice(["grocery", "restaurant", "gas_station"]),
                "country": "US",
                "home_country": "US",
                "occurred_at": base_time + pd.Timedelta(minutes=i),
                "is_fraud": False,
                "card_tx_count_1h": rng.randint(0, 2),
                "card_amount_sum_1h": rng.uniform(0, 200),
                "user_tx_count_1h": rng.randint(0, 2),
                "is_new_country": False,
            }
        )

    for i in range(n_fraud):
        rows.append(
            {
                "transaction_id": f"fraud-{i}",
                "user_id": f"user-{i % 40}",
                "card_id": f"card-{i % 40}",
                "amount": rng.uniform(500, 3000),
                "merchant_category": rng.choice(["electronics", "jewelry", "online_retail"]),
                "country": rng.choice(["RU", "NG", "CN"]),
                "home_country": "US",
                "occurred_at": base_time + pd.Timedelta(minutes=i),
                "is_fraud": True,
                "card_tx_count_1h": rng.randint(4, 8),
                "card_amount_sum_1h": rng.uniform(1000, 5000),
                "user_tx_count_1h": rng.randint(3, 6),
                "is_new_country": True,
            }
        )

    return pd.DataFrame(rows)


def test_build_model_raises_on_empty_frame():
    with pytest.raises(ValueError):
        build_model(pd.DataFrame())


def test_build_model_raises_without_both_classes():
    df = _synthetic_transactions(n_legit=50, n_fraud=0)
    with pytest.raises(ValueError):
        build_model(df)


def test_model_separates_fraud_pattern_from_legit():
    df = _synthetic_transactions()
    model = build_model(df)

    assert model.num_transactions == len(df)
    assert model.num_fraud == df["is_fraud"].sum()
    # a clearly separable synthetic pattern should train to a strong AUC
    assert model.auc is not None
    assert model.auc > 0.85

    fraud_like = {
        "amount": 2500.0,
        "card_tx_count_1h": 7,
        "card_amount_sum_1h": 4000.0,
        "user_tx_count_1h": 5,
        "hour_of_day": 3,
        "is_new_country": 1,
        "is_foreign": 1,
        "merchant_category": "electronics",
    }
    legit_like = {
        "amount": 40.0,
        "card_tx_count_1h": 1,
        "card_amount_sum_1h": 60.0,
        "user_tx_count_1h": 1,
        "hour_of_day": 14,
        "is_new_country": 0,
        "is_foreign": 0,
        "merchant_category": "grocery",
    }
    assert model.score(fraud_like) > model.score(legit_like)


def test_heuristic_score_ranks_fraud_pattern_higher():
    fraud_like = {
        "amount": 2500.0,
        "card_tx_count_1h": 7,
        "is_new_country": True,
        "is_foreign": True,
    }
    legit_like = {
        "amount": 40.0,
        "card_tx_count_1h": 1,
        "is_new_country": False,
        "is_foreign": False,
    }
    assert heuristic_score(fraud_like) > heuristic_score(legit_like)
    assert 0.0 <= heuristic_score(fraud_like) <= 1.0
