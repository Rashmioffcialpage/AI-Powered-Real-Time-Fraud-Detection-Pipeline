"""Real-time velocity features backed by Redis.

Uses per-minute buckets (`velocity:{card_id}:{epoch_minute}`) rather than a
sorted set: O(window_minutes) reads/writes with no unbounded growth, and
each bucket self-expires. This is the standard "fixed window" approximation
of a sliding window used for cheap real-time velocity checks.
"""

from datetime import datetime

import redis.asyncio as redis

from .config import settings

WINDOW_MINUTES = 60
BUCKET_TTL_SECONDS = (WINDOW_MINUTES + 5) * 60

_client: redis.Redis | None = None


def get_client() -> redis.Redis:
    global _client
    if _client is None:
        _client = redis.from_url(settings.redis_url, decode_responses=True)
    return _client


async def close() -> None:
    if _client:
        await _client.close()


def _epoch_minute(ts: datetime) -> int:
    return int(ts.timestamp() // 60)


async def record_transaction(
    transaction_id: str, card_id: str, user_id: str, amount: float, country: str, ts: datetime
) -> None:
    """Idempotency guard: a Kafka consumer retry re-delivers the same
    message, but HINCRBY isn't naturally idempotent like the Postgres
    ON CONFLICT DO NOTHING inserts are. SET NX ensures each transaction_id
    only ever increments the velocity counters once."""
    client = get_client()
    guard_key = f"processed:{transaction_id}"
    first_time = await client.set(guard_key, "1", nx=True, ex=BUCKET_TTL_SECONDS)
    if not first_time:
        return

    minute = _epoch_minute(ts)

    pipe = client.pipeline()
    card_key = f"velocity:card:{card_id}:{minute}"
    pipe.hincrby(card_key, "count", 1)
    pipe.hincrbyfloat(card_key, "amount_sum", amount)
    pipe.expire(card_key, BUCKET_TTL_SECONDS)

    user_key = f"velocity:user:{user_id}:{minute}"
    pipe.hincrby(user_key, "count", 1)
    pipe.expire(user_key, BUCKET_TTL_SECONDS)

    pipe.sadd(f"user:{user_id}:countries", country)
    await pipe.execute()


async def _sum_window(client: redis.Redis, key_prefix: str, ts: datetime) -> tuple[int, float]:
    minute = _epoch_minute(ts)
    keys = [f"{key_prefix}:{m}" for m in range(minute - WINDOW_MINUTES + 1, minute + 1)]

    pipe = client.pipeline()
    for key in keys:
        pipe.hgetall(key)
    results = await pipe.execute()

    count = 0
    amount_sum = 0.0
    for bucket in results:
        if not bucket:
            continue
        count += int(bucket.get("count", 0))
        amount_sum += float(bucket.get("amount_sum", 0.0))
    return count, amount_sum


async def get_velocity_features(card_id: str, user_id: str, ts: datetime) -> dict:
    client = get_client()
    card_count, card_amount_sum = await _sum_window(client, f"velocity:card:{card_id}", ts)
    user_count, _ = await _sum_window(client, f"velocity:user:{user_id}", ts)
    return {
        "card_tx_count_1h": card_count,
        "card_amount_sum_1h": card_amount_sum,
        "user_tx_count_1h": user_count,
    }


async def is_new_country_for_user(user_id: str, country: str) -> bool:
    client = get_client()
    return not await client.sismember(f"user:{user_id}:countries", country)
