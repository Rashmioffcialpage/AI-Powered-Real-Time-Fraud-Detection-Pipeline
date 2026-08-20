import json
import logging
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from .config import TOPIC_TRANSACTIONS, settings
from .kafka_producer import producer
from .models import Transaction, TransactionIn

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("transaction-api")

TRANSACTIONS_INGESTED = Counter(
    "transactions_ingested_total", "Number of transactions ingested"
)
INGEST_LATENCY = Histogram("transaction_api_ingest_latency_seconds", "Ingest latency")

redis_client: redis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    await producer.start()
    redis_client = redis.from_url(settings.redis_url, decode_responses=True)
    logger.info("transaction-api ready")
    yield
    await producer.stop()
    if redis_client:
        await redis_client.close()


app = FastAPI(title="Transaction API", lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/transactions", status_code=202)
async def ingest_transaction(tx_in: TransactionIn):
    tx = Transaction(**tx_in.model_dump())
    with INGEST_LATENCY.time():
        await producer.send(
            TOPIC_TRANSACTIONS, key=tx.kafka_key(), value=json.loads(tx.model_dump_json())
        )
    TRANSACTIONS_INGESTED.inc()
    return {"transaction_id": str(tx.transaction_id), "status": "queued"}


@app.get("/transactions/{transaction_id}/decision")
async def get_decision(transaction_id: str):
    """Polling endpoint: the fraud-decision service writes the final
    score/decision to Redis (short TTL) once the async pipeline finishes."""
    assert redis_client is not None
    cached = await redis_client.get(f"decision:{transaction_id}")
    if not cached:
        return {"transaction_id": transaction_id, "status": "pending"}
    return {"transaction_id": transaction_id, "status": "scored", **json.loads(cached)}
