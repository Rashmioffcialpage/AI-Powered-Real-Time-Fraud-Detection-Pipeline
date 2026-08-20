import asyncio
import json
import logging
from datetime import datetime

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from . import db, feature_store
from .config import DEAD_LETTER_TOPIC, TOPIC_FRAUD_SCORES, TOPIC_TRANSACTIONS, settings
from .features import build_features
from .metrics import FRAUD_SCORE, PROCESSING_LATENCY, TRANSACTIONS_CONSUMED, TRANSACTIONS_FAILED
from .model import FraudModel, heuristic_score

logger = logging.getLogger(__name__)

MAX_RETRIES = 3


class TransactionConsumer:
    def __init__(self, model_state: dict) -> None:
        self._model_state = model_state
        self._consumer: AIOKafkaConsumer | None = None
        self._producer: AIOKafkaProducer | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            TOPIC_TRANSACTIONS,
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
        logger.info("fraud-scorer consumer started on topic=%s", TOPIC_TRANSACTIONS)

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
        tx = msg.value
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                with PROCESSING_LATENCY.time():
                    await self._process(tx)
                TRANSACTIONS_CONSUMED.labels(outcome="success").inc()
                return
            except Exception as exc:  # noqa: BLE001 - route all failures to retry/DLQ
                logger.warning(
                    "processing failed (attempt %s/%s) transaction=%s: %s",
                    attempt,
                    MAX_RETRIES,
                    tx.get("transaction_id"),
                    exc,
                )
                if attempt < MAX_RETRIES:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                TRANSACTIONS_CONSUMED.labels(outcome="dead_letter").inc()
                TRANSACTIONS_FAILED.inc()
                await self._send_to_dlq(tx, str(exc))

    async def _process(self, tx: dict) -> None:
        # idempotent: ON CONFLICT DO NOTHING on transaction_id / UNIQUE(transaction_id)
        await db.insert_transaction(tx)

        features = await build_features(tx)
        await feature_store.record_transaction(
            tx["transaction_id"],
            tx["card_id"],
            tx["user_id"],
            float(tx["amount"]),
            tx["country"],
            datetime.fromisoformat(tx["occurred_at"]),
        )

        model: FraudModel | None = self._model_state.get("model")
        if model is not None:
            score = model.score(features)
            model_version = model.version
        else:
            score = heuristic_score(features)
            model_version = "heuristic-v1"

        FRAUD_SCORE.observe(score)
        await db.insert_fraud_score(tx["transaction_id"], model_version, score, features)

        assert self._producer is not None
        await self._producer.send_and_wait(
            TOPIC_FRAUD_SCORES,
            key=tx["card_id"],
            value={
                "transaction_id": tx["transaction_id"],
                "user_id": tx["user_id"],
                "card_id": tx["card_id"],
                "amount": tx["amount"],
                "model_version": model_version,
                "score": score,
                "features": features,
            },
        )

    async def _send_to_dlq(self, tx: dict, error: str) -> None:
        assert self._producer is not None
        payload = {"original_topic": TOPIC_TRANSACTIONS, "error": error, "transaction": tx}
        await self._producer.send_and_wait(DEAD_LETTER_TOPIC, value=payload)
        logger.error("sent to DLQ (%s): %s", DEAD_LETTER_TOPIC, error)
