# AI-Powered Real-Time Fraud Detection Pipeline

<img width="1470" height="803" alt="Screenshot 2026-08-20 at 2 21 46 PM" src="https://github.com/user-attachments/assets/7f46b8c0-d730-4477-8d69-74102b20c417" />


A transaction enters the system, Kafka receives it, a streaming service
engineers features and scores it with an ML model, and suspicious
transactions trigger an alert — end to end in milliseconds.

```
Transaction API → Kafka → Stream Processor → ML Model → Fraud Decision → Alert Service
```

## Architecture

```mermaid
flowchart LR
    Client[Client / synthetic\ntraffic generator] -->|POST /transactions| API[transaction-api\nFastAPI]

    API -->|produce| K[(Apache Kafka)]
    K -->|transactions| Scorer[fraud-scorer\nstream processor + ML inference]

    Scorer -->|writes tx +\nidempotent insert| PG[(PostgreSQL)]
    Scorer <-->|velocity features\nSET NX idempotency guard| Redis[(Redis)]
    Scorer -.retry x3, then dead-letter.-> DLQ1[(fraud-scorer-dlq)]
    Scorer -->|produce| K2[(fraud-scores)]

    K2 --> Decision[fraud-decision\nthreshold + alerting]
    Decision -->|writes alert| PG
    Decision -->|caches decision| Redis
    Decision -.retry x3, then dead-letter.-> DLQ2[(fraud-decision-dlq)]
    Decision -->|produce on flag| Alerts[(fraud-alerts)]
    Decision -->|produce on\nversion change| ModelEvents[(model-events)]

    API -->|GET .../decision\npolls cache| Redis

    Cron[fraud-training\nCronJob] -->|reads labeled tx| PG
    Cron -->|writes| Model[(shared model volume)]
    Scorer -->|reload-poll reads| Model

    API -.metrics.-> Prom[Prometheus]
    Scorer -.metrics.-> Prom
    Decision -.metrics.-> Prom
    KafkaExp[kafka-exporter\nconsumer lag] -.metrics.-> Prom
    Prom --> Grafana
```

## Services

| Service | Responsibility | Port |
|---|---|---|
| `transaction-api` | Validates and ingests transactions, publishes to Kafka, exposes a decision-polling endpoint backed by Redis, and a live WebSocket feed | 8000 |
| `fraud-scorer` | Consumes `transactions`, engineers real-time velocity features, scores with the fraud model, persists + publishes to `fraud-scores` | 8001 |
| `fraud-decision` | Consumes `fraud-scores`, applies the alert threshold, writes alerts, publishes `fraud-alerts` / `model-events` | 8002 |

## Kafka topics

- `transactions` — incoming transaction events
- `fraud-scores` — model output per transaction (score + features used)
- `fraud-alerts` — transactions that crossed the alert threshold
- `model-events` — emitted whenever fraud-decision observes a new model version in the scoring stream
- `fraud-scorer-dlq` / `fraud-decision-dlq` — dead-letter queues per consumer, after 3 retries with backoff

## Fraud model

`services/fraud-scorer/app/model.py` trains a scikit-learn `Pipeline`
(`StandardScaler` + `OneHotEncoder` → `GradientBoostingClassifier`) on
historical labeled transactions. Features:

- `amount`, `hour_of_day`
- `card_tx_count_1h`, `card_amount_sum_1h`, `user_tx_count_1h` — velocity
- `is_new_country`, `is_foreign` — geography signals
- `merchant_category` — one-hot encoded

Training and serving **must** compute these identically. Training derives
velocity/new-country features from historical rows using SQL window
functions (`RANGE BETWEEN INTERVAL '1 hour' PRECEDING`); serving computes
the live equivalent from Redis (`app/feature_store.py`) before recording
the current transaction's own state — see the comments in both files.

Training is decoupled from serving, same pattern as the recommendation
platform:

- **Training** (`app/train.py`) reads from Postgres, writes a versioned
  pickle artifact (pipeline + AUC + metadata) to a shared volume. Runs
  as a one-off job locally, or the `fraud-training` Kubernetes CronJob —
  a single writer, on a schedule.
- **Serving** (`app/main.py`) never trains in-process. Every replica polls
  the artifact's mtime and reloads on change. Before the first artifact
  exists, `fraud-scorer` falls back to a small rule-based heuristic
  (`model.heuristic_score`) so the pipeline isn't silent at cold start.

## Live updates (WebSocket)

`GET /transactions/{id}/decision` is poll-based. For a live feed instead,
`fraud-decision` broadcasts every scored decision (score, alert flag, reason)
on the Redis Pub/Sub channel `fraud-decisions` as soon as it finishes
scoring — no polling delay. `transaction-api` fans that out to browsers:

- `ws://localhost:8000/ws/decisions` — raw WebSocket feed, one JSON message
  per scored transaction
- `http://localhost:8000/live` — a small built-in dashboard that connects to
  the socket above and renders each decision as it arrives, alerts
  highlighted

Pub/Sub has no delivery guarantee by design — the durable record of a
decision stays the `decision:{id}` Redis key (read by the polling endpoint)
and the Postgres `fraud_alerts` row; the WebSocket feed is a real-time
convenience layer on top, not a system of record.

## Idempotent processing

- Postgres: `transactions.transaction_id` and `fraud_scores.transaction_id`
  / `fraud_alerts.transaction_id` are `UNIQUE`; all inserts use
  `ON CONFLICT DO NOTHING`.
- Kafka producers use `enable_idempotence=True, acks="all"`.
- Redis velocity counters are **not** naturally idempotent (`HINCRBY` isn't
  a no-op on replay), so `feature_store.record_transaction` is guarded by
  a `SET NX` per `transaction_id` — a retried message increments the
  velocity buckets at most once. See the comment in `feature_store.py`.

## Running locally (Docker Compose)

```bash
docker compose up -d --build
./scripts/create_topics.sh

# generate labeled synthetic transactions (bursty fraud patterns included)
pip install httpx
python scripts/generate_synthetic_transactions.py --transactions 3000

# train the first fraud model from the traffic above
docker compose run --rm fraud-scorer python -m app.train

curl -s -X POST localhost:8000/transactions \
  -H 'content-type: application/json' \
  -d '{"user_id":"user-1","card_id":"card-1-a","amount":45.20,"merchant_category":"grocery","country":"US","home_country":"US"}'

# poll for the async decision (transaction_id from the response above)
curl -s localhost:8000/transactions/<transaction_id>/decision | jq
```

- Transaction API: http://localhost:8000/docs
- Fraud scorer: http://localhost:8001/docs
- Kafka UI: http://localhost:8085
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3001 (admin/admin) — "Fraud Detection Pipeline Overview" dashboard is auto-provisioned with transactions/sec, latency, fraud rate, Kafka consumer lag, DLQ rate, and model score distribution
  (host port 3001, not Grafana's usual 3000 — kept free for other projects; internal container port is still 3000)

## Running on Kubernetes / AWS EKS

Against any cluster (local kind/minikube, or a cloud one you already have):

```bash
kubectl apply -f infra/k8s/00-namespace.yaml
kubectl create configmap postgres-init-sql \
  --from-file=infra/sql/init.sql \
  -n fraud-detection --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/
```

To provision the EKS cluster + RDS/ElastiCache/ECR this section describes
from scratch, `infra/aws/` has the Terraform for it —
see [infra/aws/README.md](infra/aws/README.md) (note: this creates billed
AWS resources; nothing runs `terraform apply` on its own).

Production notes baked into the manifests:

- **Postgres / Redis** are demo-grade in-cluster StatefulSets/Deployments.
  On EKS, prefer **Amazon RDS/Aurora** and **ElastiCache**.
- **Kafka** is a single-broker KRaft StatefulSet for demo purposes; run it
  via the **Strimzi operator** in production.
- **Model artifacts** live on a `ReadWriteMany` PVC (needs the
  `aws-efs-csi-driver` + an EFS StorageClass on EKS).
- **Autoscaling**: HPAs scale on CPU today. `fraud-scorer` in particular
  should scale on **Kafka consumer lag** via KEDA — see the note in
  `infra/k8s/06-fraud-scorer.yaml`. `kafka-exporter` is already deployed
  and scraped, so the lag metric (`kafka_consumergroup_lag`) is available
  to wire a `ScaledObject` to.
- **Monitoring**: `infra/k8s/09-servicemonitors.yaml` +
  `infra/k8s/10-kafka-exporter.yaml` wire the services and Kafka lag into
  a `kube-prometheus-stack` install.
- Container images referenced (`rashmioffcialpage/*:latest`) assume you
  build and push `services/*/Dockerfile` to your own registry first.

## Testing

```bash
pip install -r services/fraud-scorer/requirements.txt pytest
pytest tests/
```

`tests/test_fraud_model.py` unit-tests the classifier against synthetic
labeled transactions (no Postgres needed) — verifying it actually
separates a clear fraud pattern (foreign, high-velocity, high-amount) from
normal traffic, and that the heuristic cold-start fallback behaves
sensibly.

CI (`.github/workflows/ci.yml`) runs this suite plus a Docker build of all
three services and a Kubernetes manifest lint on every push/PR.

## Benchmarks

```bash
pip install httpx  # if not already installed
python scripts/benchmark.py --transactions 500 --concurrency 20
```

Measures two numbers against a running stack: ingest throughput/latency
(`POST /transactions`) and end-to-end **detection latency** — wall-clock
time from submitting a transaction to a scored decision being available,
which is the metric that actually matters for a real-time fraud system.
Run it after training a model (`docker compose run --rm fraud-scorer
python -m app.train`) — a cold-start heuristic-scored run isn't
representative of steady-state latency.

**Sample run** (300 transactions, concurrency 20, single-node Docker
Compose on Apple Silicon — not a sized-for-load production number, a
reproducible local baseline):

| Metric | p50 | p95 | p99 |
|---|---|---|---|
| Ingest latency (`POST /transactions`) | 37.5ms | 117.7ms | 190.7ms |
| End-to-end detection latency | 505ms | 781ms | 798ms |

Ingest throughput: 380.8 tx/s. 300/300 transactions scored within the 15s
timeout — 100% of the pipeline's async hops (Kafka → fraud-scorer → Redis
velocity features → model inference → fraud-decision → cache) completed
in under 800ms end to end.

## Production features implemented

- Idempotent ingestion (`transaction_id` UUID, `ON CONFLICT DO NOTHING`, Redis `SET NX` guard for velocity state)
- Retry with backoff (3 attempts) + dead-letter Kafka topics on both consumers
- Model versioning (`fraud-gbc-v<timestamp>`, `/admin/retrain`, `model-events` topic, `fraud_model_*` Prometheus gauges)
- Kubernetes HPAs on every service; CronJob-owned training keeps scorer replicas stateless
- `/healthz` + `/metrics` (Prometheus) on all three services
- Grafana dashboard: transactions/sec, latency, fraud rate, Kafka consumer lag, model score distribution
- Structured logging via Python `logging`

## Tech stack

Python · FastAPI · Apache Kafka · PostgreSQL · Redis · Docker · Kubernetes
· AWS EKS-ready manifests · Prometheus · Grafana · scikit-learn (gradient
boosted trees)

## Technical decisions

[TECHNICAL_DECISIONS.md](TECHNICAL_DECISIONS.md) — why Kafka over direct
service calls, why training/serving are decoupled processes, why Redis
Pub/Sub over a second Kafka consumer group for live updates, and the other
architectural trade-offs in this repo, with alternatives considered.
