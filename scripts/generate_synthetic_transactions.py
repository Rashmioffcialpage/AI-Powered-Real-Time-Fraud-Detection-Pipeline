"""Generates synthetic transaction traffic (mostly legitimate, some fraud
patterns) against the transaction API, so the fraud model has labeled data
to train on. In this demo, `is_fraud` is generated ground truth standing in
for a historical labeled dataset — real production traffic would never
carry this label at ingestion time.

Usage:
    python scripts/generate_synthetic_transactions.py --transactions 3000 --api-url http://localhost:8000
"""

import argparse
import random
import time

import httpx

COUNTRIES = ["US", "GB", "DE", "FR", "BR", "NG", "RU", "CN"]
MERCHANT_CATEGORIES = ["grocery", "electronics", "travel", "restaurant", "gas_station", "online_retail", "jewelry"]

NUM_USERS = 60


def make_users() -> list[dict]:
    users = []
    for i in range(1, NUM_USERS + 1):
        user_id = f"user-{i}"
        users.append(
            {
                "user_id": user_id,
                "home_country": random.choice(COUNTRIES[:4]),  # legit users cluster in a few countries
                "cards": [f"card-{i}-{c}" for c in range(1, random.randint(1, 2) + 1)],
            }
        )
    return users


def legit_transaction(user: dict) -> dict:
    return {
        "user_id": user["user_id"],
        "card_id": random.choice(user["cards"]),
        "amount": round(random.lognormvariate(3.2, 0.9), 2),  # mostly small, occasional larger purchase
        "currency": "USD",
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "country": user["home_country"],
        "home_country": user["home_country"],
        "is_fraud": False,
    }


def fraud_transaction(user: dict) -> dict:
    foreign = random.choice([c for c in COUNTRIES if c != user["home_country"]])
    return {
        "user_id": user["user_id"],
        "card_id": random.choice(user["cards"]),
        "amount": round(random.uniform(300, 3000), 2),  # fraud skews toward larger amounts
        "currency": "USD",
        "merchant_category": random.choice(["electronics", "jewelry", "online_retail"]),
        "country": foreign,
        "home_country": user["home_country"],
        "is_fraud": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--transactions", type=int, default=3000)
    parser.add_argument("--fraud-rate", type=float, default=0.04)
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--sleep", type=float, default=0.0, help="seconds between transactions")
    args = parser.parse_args()

    users = make_users()
    sent = 0
    with httpx.Client(timeout=5.0) as client:
        for _ in range(args.transactions):
            user = random.choice(users)
            is_fraud_burst = random.random() < args.fraud_rate

            # fraud is modeled as a burst of 2-4 rapid transactions on one
            # card (a velocity spike) rather than a single isolated event,
            # since that's the signal card_tx_count_1h is designed to catch
            batch = (
                [fraud_transaction(user) for _ in range(random.randint(2, 4))]
                if is_fraud_burst
                else [legit_transaction(user)]
            )

            for tx in batch:
                resp = client.post(f"{args.api_url}/transactions", json=tx)
                if resp.status_code == 202:
                    sent += 1
                else:
                    print(f"failed: {resp.status_code} {resp.text}")
                if args.sleep:
                    time.sleep(args.sleep)

        print(f"sent {sent} transactions to {args.api_url}")


if __name__ == "__main__":
    main()
