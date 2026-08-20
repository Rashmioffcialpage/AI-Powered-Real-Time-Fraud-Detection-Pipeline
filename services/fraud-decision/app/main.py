import logging
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import db
from .config import settings
from .consumer import ScoreConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("fraud-decision")

redis_client: redis.Redis | None = None
consumer: ScoreConsumer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, consumer
    redis_client = redis.from_url(settings.redis_url, decode_responses=True)
    await db.init_pool()

    consumer = ScoreConsumer(redis_client)
    await consumer.start()

    logger.info("fraud-decision ready (alert_threshold=%.2f)", settings.alert_threshold)
    yield

    await consumer.stop()
    await db.close_pool()
    await redis_client.close()


app = FastAPI(title="Fraud Decision Service", lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
