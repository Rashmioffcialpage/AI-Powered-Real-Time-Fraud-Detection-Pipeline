from datetime import datetime

from . import feature_store


async def build_features(tx: dict) -> dict:
    """Assembles the exact feature set FraudModel.FEATURE_COLUMNS expects,
    combining the transaction payload with live Redis velocity state.
    Must be called BEFORE feature_store.record_transaction for this tx, so
    `is_new_country` reflects state prior to this transaction."""
    occurred_at = datetime.fromisoformat(tx["occurred_at"])

    is_new_country = await feature_store.is_new_country_for_user(tx["user_id"], tx["country"])
    velocity = await feature_store.get_velocity_features(tx["card_id"], tx["user_id"], occurred_at)

    return {
        "amount": float(tx["amount"]),
        "card_tx_count_1h": velocity["card_tx_count_1h"],
        "card_amount_sum_1h": velocity["card_amount_sum_1h"],
        "user_tx_count_1h": velocity["user_tx_count_1h"],
        "hour_of_day": occurred_at.hour,
        "is_new_country": int(is_new_country),
        "is_foreign": int(tx["country"] != tx["home_country"]),
        "merchant_category": tx["merchant_category"],
    }
