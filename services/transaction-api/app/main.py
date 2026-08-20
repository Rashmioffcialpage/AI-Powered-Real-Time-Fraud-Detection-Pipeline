import json
import logging
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from .config import DECISIONS_CHANNEL, TOPIC_TRANSACTIONS, settings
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


@app.websocket("/ws/decisions")
async def ws_decisions(websocket: WebSocket):
    """Live feed: every decision fraud-decision scores is broadcast here as
    it happens, over the DECISIONS_CHANNEL Redis Pub/Sub channel — clients
    no longer have to poll GET /transactions/{id}/decision."""
    assert redis_client is not None
    await websocket.accept()
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(DECISIONS_CHANNEL)
    try:
        async for message in pubsub.listen():
            if message["type"] != "message":
                continue
            await websocket.send_text(message["data"])
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(DECISIONS_CHANNEL)
        await pubsub.close()


@app.get("/live", response_class=HTMLResponse)
async def live_view():
    """Minimal live dashboard: opens /ws/decisions and renders each scored
    transaction as it arrives, newest first, alerts highlighted."""
    return """
<!doctype html>
<html>
<head>
<title>Fraud Detection — Live Feed</title>
<meta charset="utf-8">
<style>
  body { font-family: -apple-system, system-ui, sans-serif; background: #0b0f14; color: #e6edf3; margin: 0; padding: 2rem; }
  h1 { font-size: 1.1rem; font-weight: 600; color: #9fb3c8; margin: 0 0 1rem; }
  #status { font-size: 0.8rem; color: #6b7c8f; margin-bottom: 1rem; }
  table { width: 100%; border-collapse: collapse; font-size: 0.85rem; }
  th, td { text-align: left; padding: 0.5rem 0.75rem; border-bottom: 1px solid #1c2530; }
  th { color: #6b7c8f; font-weight: 500; text-transform: uppercase; font-size: 0.7rem; letter-spacing: 0.05em; }
  tr.alert { background: rgba(248, 81, 73, 0.12); }
  tr.alert td.score { color: #f85149; font-weight: 600; }
  td.score { font-variant-numeric: tabular-nums; }
  .badge { display: inline-block; padding: 0.1rem 0.5rem; border-radius: 999px; font-size: 0.7rem; }
  .badge.alert { background: #f85149; color: #0b0f14; }
  .badge.ok { background: #2ea043; color: #0b0f14; }
</style>
</head>
<body>
<h1>Fraud Detection Pipeline — Live Decisions</h1>
<div id="status">connecting…</div>
<table>
  <thead><tr><th>Time</th><th>Transaction</th><th>User</th><th>Score</th><th>Decision</th><th>Reason</th></tr></thead>
  <tbody id="rows"></tbody>
</table>
<script>
  const status = document.getElementById('status');
  const rows = document.getElementById('rows');
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${proto}://${location.host}/ws/decisions`);

  ws.onopen = () => status.textContent = 'live — connected';
  ws.onclose = () => status.textContent = 'disconnected';
  ws.onerror = () => status.textContent = 'connection error';

  ws.onmessage = (evt) => {
    const d = JSON.parse(evt.data);
    const tr = document.createElement('tr');
    if (d.is_alert) tr.className = 'alert';
    const time = new Date(d.ts * 1000).toLocaleTimeString();
    tr.innerHTML = `
      <td>${time}</td>
      <td>${d.transaction_id.slice(0, 8)}…</td>
      <td>${d.user_id}</td>
      <td class="score">${d.score.toFixed(3)}</td>
      <td><span class="badge ${d.is_alert ? 'alert' : 'ok'}">${d.is_alert ? 'ALERT' : 'ok'}</span></td>
      <td>${d.reason || ''}</td>
    `;
    rows.prepend(tr);
    while (rows.children.length > 200) rows.removeChild(rows.lastChild);
  };
</script>
</body>
</html>
"""
