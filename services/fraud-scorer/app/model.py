"""Fraud classifier: a scikit-learn Pipeline (preprocessing + gradient
boosted trees) trained on historical labeled transactions.

Feature definitions here MUST mirror `features.py` (used for real-time
serving) — the training query below reproduces "amount seen on this
card/user in the trailing hour" and "is this a country we've never seen
for this user" using SQL window functions over historical data, since we
obviously can't replay Redis state from the past.
"""

from __future__ import annotations

import pickle
import time
from dataclasses import dataclass, field

import pandas as pd
import psycopg2
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

MODEL_VERSION_PREFIX = "fraud-gbc-v"

NUMERIC_FEATURES = [
    "amount",
    "card_tx_count_1h",
    "card_amount_sum_1h",
    "user_tx_count_1h",
    "hour_of_day",
]
BINARY_FEATURES = ["is_new_country", "is_foreign"]
CATEGORICAL_FEATURES = ["merchant_category"]
FEATURE_COLUMNS = NUMERIC_FEATURES + BINARY_FEATURES + CATEGORICAL_FEATURES


@dataclass
class FraudModel:
    version: str
    pipeline: Pipeline
    trained_at: float = field(default_factory=time.time)
    num_transactions: int = 0
    num_fraud: int = 0
    auc: float | None = None

    def score(self, features: dict) -> float:
        row = pd.DataFrame([{col: features.get(col) for col in FEATURE_COLUMNS}])
        return float(self.pipeline.predict_proba(row)[0][1])

    def save(self, path: str) -> None:
        with open(path, "wb") as f:
            pickle.dump(self, f)

    @staticmethod
    def load(path: str) -> "FraudModel":
        with open(path, "rb") as f:
            return pickle.load(f)


_TRAINING_QUERY = """
    SELECT
        transaction_id,
        user_id,
        card_id,
        amount,
        merchant_category,
        country,
        home_country,
        occurred_at,
        is_fraud,
        (count(*) OVER w_card) - 1 AS card_tx_count_1h,
        (sum(amount) OVER w_card) - amount AS card_amount_sum_1h,
        (count(*) OVER w_user) - 1 AS user_tx_count_1h,
        (row_number() OVER (PARTITION BY user_id, country ORDER BY occurred_at) = 1) AS is_new_country
    FROM transactions
    WHERE is_fraud IS NOT NULL
    WINDOW
        w_card AS (PARTITION BY card_id ORDER BY occurred_at
                    RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW),
        w_user AS (PARTITION BY user_id ORDER BY occurred_at
                    RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW)
    ORDER BY occurred_at
"""


def _load_labeled_transactions(database_url: str) -> pd.DataFrame:
    with psycopg2.connect(database_url) as conn:
        return pd.read_sql(_TRAINING_QUERY, conn)


def train_model(database_url: str) -> FraudModel:
    df = _load_labeled_transactions(database_url)
    return build_model(df)


def build_model(df: pd.DataFrame) -> FraudModel:
    """Pure transform from a labeled transaction frame (with the window-
    function-derived velocity columns already present) to a trained model.
    Split out from train_model so it's testable without Postgres."""
    if df.empty:
        raise ValueError("no labeled transactions found to train on")
    if df["is_fraud"].nunique() < 2:
        raise ValueError("training data needs both fraud and non-fraud examples")

    df = df.copy()
    df["hour_of_day"] = pd.to_datetime(df["occurred_at"]).dt.hour
    df["is_foreign"] = (df["country"] != df["home_country"]).astype(int)
    df["is_new_country"] = df["is_new_country"].astype(int)

    X = df[FEATURE_COLUMNS]
    y = df["is_fraud"].astype(int)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    preprocessor = ColumnTransformer(
        transformers=[
            ("numeric", StandardScaler(), NUMERIC_FEATURES),
            ("binary", "passthrough", BINARY_FEATURES),
            ("categorical", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL_FEATURES),
        ]
    )
    pipeline = Pipeline(
        steps=[
            ("preprocess", preprocessor),
            (
                "classifier",
                GradientBoostingClassifier(n_estimators=150, max_depth=3, random_state=42),
            ),
        ]
    )
    pipeline.fit(X_train, y_train)

    auc = None
    if y_test.nunique() == 2:
        auc = float(roc_auc_score(y_test, pipeline.predict_proba(X_test)[:, 1]))

    return FraudModel(
        version=f"{MODEL_VERSION_PREFIX}{int(time.time())}",
        pipeline=pipeline,
        num_transactions=len(df),
        num_fraud=int(y.sum()),
        auc=auc,
    )


HEURISTIC_VERSION = "heuristic-v1"


def heuristic_score(features: dict) -> float:
    """Rule-based fallback used only before the first trained model artifact
    exists (cold start: no labeled data trained yet). Crude but keeps the
    pipeline producing meaningful signal instead of nothing."""
    score = 0.0
    if features["is_new_country"]:
        score += 0.35
    if features["is_foreign"]:
        score += 0.15
    if features["amount"] > 1000:
        score += 0.25
    if features["card_tx_count_1h"] >= 5:
        score += 0.25
    return min(score, 1.0)
