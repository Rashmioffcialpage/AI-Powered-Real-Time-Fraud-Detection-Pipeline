import asyncio
import logging
import os
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import db, feature_store
from .config import settings
from .consumer import TransactionConsumer
from .metrics import MODEL_AUC, MODEL_TRAINED_AT
from .model import FraudModel, train_model

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("fraud-scorer")

BOOTSTRAP_LOCK_KEY = "fraud-scorer:bootstrap-lock"
RELOAD_POLL_SECONDS = 30

# Training is owned by the `fraud-training` CronJob (see
# infra/k8s/08-training-cronjob.yaml), writing to a shared model volume.
# This service is a pure reader: it polls the artifact's mtime and reloads
# on change, so scaling out fraud-scorer replicas never multiplies
# training load against Postgres or races writes to the same file.

model_state: dict = {"model": None, "artifact_mtime": None}
redis_client: redis.Redis | None = None
consumer: TransactionConsumer | None = None
reload_task: asyncio.Task | None = None


def _load_model_from_disk() -> FraudModel | None:
    if not os.path.exists(settings.model_path):
        return None
    try:
        return FraudModel.load(settings.model_path)
    except Exception:  # noqa: BLE001
        logger.exception("failed to load model artifact at %s", settings.model_path)
        return None


async def _bootstrap_model_if_missing() -> None:
    assert redis_client is not None
    if os.path.exists(settings.model_path):
        return

    got_lock = await redis_client.set(BOOTSTRAP_LOCK_KEY, "1", nx=True, ex=180)
    if got_lock:
        try:
            logger.info("no model artifact found, this pod is bootstrapping initial training")
            model = train_model(settings.database_url)
            os.makedirs(os.path.dirname(settings.model_path) or ".", exist_ok=True)
            model.save(settings.model_path)
        except ValueError as exc:
            logger.warning("no labeled training data yet, falling back to heuristic scoring: %s", exc)
        return

    for _ in range(24):
        if os.path.exists(settings.model_path):
            return
        await asyncio.sleep(5)


def _reload_if_changed() -> None:
    if not os.path.exists(settings.model_path):
        return
    mtime = os.path.getmtime(settings.model_path)
    if mtime == model_state["artifact_mtime"]:
        return
    model = _load_model_from_disk()
    if model is None:
        return
    model_state["model"] = model
    model_state["artifact_mtime"] = mtime
    MODEL_TRAINED_AT.set(model.trained_at)
    if model.auc is not None:
        MODEL_AUC.set(model.auc)
    logger.info(
        "loaded model version=%s (auc=%s, n=%d, fraud=%d)",
        model.version,
        model.auc,
        model.num_transactions,
        model.num_fraud,
    )


async def _reload_loop() -> None:
    while True:
        try:
            _reload_if_changed()
        except Exception:  # noqa: BLE001
            logger.exception("model reload check failed")
        await asyncio.sleep(RELOAD_POLL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, consumer, reload_task
    redis_client = redis.from_url(settings.redis_url, decode_responses=True)

    await db.init_pool()
    await _bootstrap_model_if_missing()
    _reload_if_changed()

    consumer = TransactionConsumer(model_state)
    await consumer.start()

    reload_task = asyncio.create_task(_reload_loop())
    logger.info("fraud-scorer ready")
    yield

    reload_task.cancel()
    await consumer.stop()
    await db.close_pool()
    await feature_store.close()
    await redis_client.close()


app = FastAPI(title="Fraud Scorer", lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "model_loaded": model_state["model"] is not None}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/admin/retrain")
async def retrain():
    """Manual/out-of-band retrain trigger (mirrors what the CronJob does)."""
    try:
        model = train_model(settings.database_url)
    except ValueError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    os.makedirs(os.path.dirname(settings.model_path) or ".", exist_ok=True)
    model.save(settings.model_path)
    _reload_if_changed()
    return {"version": model.version, "auc": model.auc, "num_transactions": model.num_transactions}
