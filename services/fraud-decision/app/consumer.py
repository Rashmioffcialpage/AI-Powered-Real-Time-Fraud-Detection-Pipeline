import asyncio
import json
import logging
import time

import redis.asyncio as redis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from . import db
from .config import (
    DEAD_LETTER_TOPIC,
    DECISIONS_CHANNEL,
    TOPIC_FRAUD_ALERTS,
    TOPIC_FRAUD_SCORES,
    TOPIC_MODEL_EVENTS,
    settings,
)
from .metrics import ALERTS_RAISED, DECISION_LATENCY, FRAUD_RATE, SCORES_PROCESSED

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
RATE_WINDOW_MINUTES = 5


class ScoreConsumer:
    def __init__(self, redis_client: redis.Redis) -> None:
        self._redis = redis_client
        self._consumer: AIOKafkaConsumer | None = None
        self._producer: AIOKafkaProducer | None = None
        self._task: asyncio.Task | None = None
        self._last_model_version: str | None = None

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            TOPIC_FRAUD_SCORES,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            enable_idempotence=True,
            acks="all",
        )
        await self._consumer.start()
        await self._producer.start()
        self._task = asyncio.create_task(self._run())
        logger.info("fraud-decision consumer started on topic=%s", TOPIC_FRAUD_SCORES)

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
        if self._consumer:
            await self._consumer.stop()
        if self._producer:
            await self._producer.stop()

    async def _run(self) -> None:
        assert self._consumer is not None
        async for msg in self._consumer:
            await self._process_with_retry(msg)
            await self._consumer.commit()

    async def _process_with_retry(self, msg) -> None:
        scored = msg.value
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                with DECISION_LATENCY.time():
                    await self._process(scored)
                SCORES_PROCESSED.labels(outcome="success").inc()
                return
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "decision failed (attempt %s/%s) transaction=%s: %s",
                    attempt,
                    MAX_RETRIES,
                    scored.get("transaction_id"),
                    exc,
                )
                if attempt < MAX_RETRIES:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                SCORES_PROCESSED.labels(outcome="dead_letter").inc()
                await self._send_to_dlq(scored, str(exc))

    async def _process(self, scored: dict) -> None:
        # The Postgres alert row is idempotent (UNIQUE transaction_id +
        # ON CONFLICT DO NOTHING); the Kafka publish to fraud-alerts and the
        # rolling-rate counters are at-least-once, not exactly-once — a
        # retry of this exact message can emit one duplicate alert event.
        # Acceptable here since downstream alerting is human-reviewed, but
        # a stricter guarantee would need an outbox pattern.
        transaction_id = scored["transaction_id"]
        score = float(scored["score"])
        is_alert = score >= settings.alert_threshold
        reason = None

        if is_alert:
            reason = self._describe_reason(scored["features"])
            # idempotent: UNIQUE(transaction_id) + ON CONFLICT DO NOTHING
            await db.insert_alert(transaction_id, scored["user_id"], score, reason)
            ALERTS_RAISED.inc()

            assert self._producer is not None
            await self._producer.send_and_wait(
                TOPIC_FRAUD_ALERTS,
                key=scored["card_id"],
                value={
                    "transaction_id": transaction_id,
                    "user_id": scored["user_id"],
                    "score": score,
                    "reason": reason,
                },
            )

        await self._cache_decision(transaction_id, score, is_alert)
        await self._publish_live(transaction_id, scored["user_id"], score, is_alert, reason)
        await self._update_rate(is_alert)
        await self._maybe_emit_model_event(scored["model_version"])

    def _describe_reason(self, features: dict) -> str:
        reasons = []
        if features.get("is_new_country"):
            reasons.append("new country for user")
        if features.get("is_foreign"):
            reasons.append("foreign transaction")
        if features.get("amount", 0) > 1000:
            reasons.append("high amount")
        if features.get("card_tx_count_1h", 0) >= 5:
            reasons.append("high card velocity (1h)")
        return "; ".join(reasons) or "model score above threshold"

    async def _cache_decision(self, transaction_id: str, score: float, is_alert: bool) -> None:
        await self._redis.set(
            f"decision:{transaction_id}",
            json.dumps({"score": score, "is_alert": is_alert}),
            ex=settings.decision_cache_ttl_seconds,
        )

    async def _publish_live(
        self, transaction_id: str, user_id: str, score: float, is_alert: bool, reason: str | None
    ) -> None:
        # Fire-and-forget broadcast for the /ws/decisions live feed. Pub/Sub
        # has no delivery guarantee (fine here — Redis GET decision:{id} and
        # the Postgres alert row above remain the durable source of truth).
        await self._redis.publish(
            DECISIONS_CHANNEL,
            json.dumps(
                {
                    "transaction_id": transaction_id,
                    "user_id": user_id,
                    "score": score,
                    "is_alert": is_alert,
                    "reason": reason,
                    "ts": time.time(),
                }
            ),
        )

    async def _update_rate(self, is_alert: bool) -> None:
        minute = int(time.time() // 60)
        pipe = self._redis.pipeline()
        pipe.hincrby(f"rate:{minute}", "total", 1)
        if is_alert:
            pipe.hincrby(f"rate:{minute}", "alerts", 1)
        pipe.expire(f"rate:{minute}", (RATE_WINDOW_MINUTES + 2) * 60)
        await pipe.execute()

        keys = [f"rate:{m}" for m in range(minute - RATE_WINDOW_MINUTES + 1, minute + 1)]
        pipe = self._redis.pipeline()
        for key in keys:
            pipe.hgetall(key)
        buckets = await pipe.execute()

        total = sum(int(b.get("total", 0)) for b in buckets if b)
        alerts = sum(int(b.get("alerts", 0)) for b in buckets if b)
        if total > 0:
            FRAUD_RATE.set(alerts / total)

    async def _maybe_emit_model_event(self, model_version: str) -> None:
        if model_version == self._last_model_version:
            return
        self._last_model_version = model_version
        assert self._producer is not None
        await self._producer.send_and_wait(
            TOPIC_MODEL_EVENTS,
            key=model_version,
            value={"model_version": model_version, "observed_at": time.time()},
        )
        logger.info("observed new model version in scoring stream: %s", model_version)

    async def _send_to_dlq(self, scored: dict, error: str) -> None:
        assert self._producer is not None
        payload = {"original_topic": TOPIC_FRAUD_SCORES, "error": error, "fraud_score": scored}
        await self._producer.send_and_wait(DEAD_LETTER_TOPIC, value=payload)
        logger.error("sent to DLQ (%s): %s", DEAD_LETTER_TOPIC, error)
