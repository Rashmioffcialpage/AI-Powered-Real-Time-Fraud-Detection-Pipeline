import json
import logging
import uuid
from datetime import datetime

import asyncpg

from .config import settings

logger = logging.getLogger(__name__)

_pool: asyncpg.Pool | None = None


async def init_pool() -> asyncpg.Pool:
    global _pool
    _pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=10)
    return _pool


async def close_pool() -> None:
    if _pool:
        await _pool.close()


async def insert_transaction(tx: dict) -> None:
    assert _pool is not None
    async with _pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO transactions
                (transaction_id, user_id, card_id, amount, currency, merchant_category,
                 country, home_country, occurred_at, is_fraud)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (transaction_id) DO NOTHING
            """,
            uuid.UUID(tx["transaction_id"]),
            tx["user_id"],
            tx["card_id"],
            tx["amount"],
            tx["currency"],
            tx["merchant_category"],
            tx["country"],
            tx["home_country"],
            datetime.fromisoformat(tx["occurred_at"]),
            tx.get("is_fraud"),
        )


async def insert_fraud_score(transaction_id: str, model_version: str, score: float, features: dict) -> None:
    assert _pool is not None
    async with _pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO fraud_scores (transaction_id, model_version, score, features)
            VALUES ($1, $2, $3, $4::jsonb)
            ON CONFLICT (transaction_id) DO NOTHING
            """,
            uuid.UUID(transaction_id),
            model_version,
            score,
            json.dumps(features),
        )
