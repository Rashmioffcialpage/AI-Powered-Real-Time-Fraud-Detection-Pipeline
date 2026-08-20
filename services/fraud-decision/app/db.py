import uuid

import asyncpg

from .config import settings

_pool: asyncpg.Pool | None = None


async def init_pool() -> asyncpg.Pool:
    global _pool
    _pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=10)
    return _pool


async def close_pool() -> None:
    if _pool:
        await _pool.close()


async def insert_alert(transaction_id: str, user_id: str, score: float, reason: str) -> None:
    assert _pool is not None
    async with _pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO fraud_alerts (transaction_id, user_id, score, reason)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (transaction_id) DO NOTHING
            """,
            uuid.UUID(transaction_id),
            user_id,
            score,
            reason,
        )
