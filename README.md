Here is the comprehensive, highly detailed version of your README. This version retains every single piece of technical depth from your original draft (Kubernetes deployment, idempotency logic, testing, and feature engineering), but structures it with clean formatting, tables, and sections so an engineering manager can easily digest the complexity.

Copy and paste this into your repository:

---

# AI-Powered Real-Time Fraud Detection Pipeline

A production-grade, event-driven architecture that ingests financial transactions, engineers ML features on the fly, and makes real-time fraud decisions in milliseconds.

When a transaction enters the system, Kafka receives it, a streaming service calculates velocity features, an ML model scores it, and suspicious transactions trigger an alert—end-to-end in **under 800ms**.

```text
Transaction API → Kafka → Stream Processor → ML Model → Fraud Decision → Alert Service

```

*(Insert your architecture image here: `<img width="1470" src="YOUR_IMAGE_URL" />`)*

---

## 🏛️ System Architecture & Services

The pipeline is fully decoupled into three independently scalable microservices:

| Service | Responsibility | Port |
| --- | --- | --- |
| **`transaction-api`** | Validates/ingests transactions, publishes to Kafka, exposes a decision-polling endpoint (Redis), and serves a live WebSocket feed. | `8000` |
| **`fraud-scorer`** | Consumes `transactions`, calculates real-time velocity features, scores via the ML model, and publishes to `fraud-scores`. | `8001` |
| **`fraud-decision`** | Consumes `fraud-scores`, applies dynamic alert thresholds, writes alerts to DB, and publishes to `fraud-alerts` / `model-events`. | `8002` |

### 📬 Kafka Topic Topology

* **`transactions`**: Raw incoming transaction events.
* **`fraud-scores`**: Model output per transaction (includes score + features used).
* **`fraud-alerts`**: Transactions that crossed the alert threshold.
* **`model-events`**: Emitted when the decision service observes a new model version.
* **`fraud-scorer-dlq` / `fraud-decision-dlq**`: Dead-letter queues for unprocessable messages (routed here after 3 retries with exponential backoff).

---

## 🧠 ML Model & Feature Engineering

The system uses a `scikit-learn` Pipeline (`StandardScaler` + `OneHotEncoder` → `GradientBoostingClassifier`) trained on historical labeled transactions.

**Model Features:**

* **Raw:** `amount`, `hour_of_day`, `merchant_category`, `is_new_country`, `is_foreign`
* **Velocity (Real-Time):** `card_tx_count_1h`, `card_amount_sum_1h`, `user_tx_count_1h`

**Training vs. Serving Parity:**
Training derives velocity features using PostgreSQL window functions (`RANGE BETWEEN INTERVAL '1 hour' PRECEDING`). Serving computes the exact live equivalent using **Redis in-memory caching** before recording the current transaction's state.

**Decoupled MLOps:**

* **Training (`app/train.py`):** Runs as a Kubernetes CronJob. Reads from Postgres, writes a versioned pickle artifact (pipeline + AUC + metadata) to a shared volume.
* **Serving (`app/main.py`):** Never trains in-process. Replicas poll the artifact's `mtime` and dynamically reload on change. At cold start, it falls back to a heuristic rules engine (`model.heuristic_score`).

---

## 🛡️ Production Reliability

### Idempotent Processing

To prevent duplicate alerts and corrupted feature states during network retries:

* **PostgreSQL:** `transaction_id` is `UNIQUE`. All inserts use `ON CONFLICT DO NOTHING`.
* **Kafka:** Producers use `enable_idempotence=True` and `acks="all"`.
* **Redis:** Because `HINCRBY` is not a no-op on replay, velocity state updates are guarded by a `SET NX` lock per `transaction_id`.

### Live Updates (WebSocket)

For real-time dashboarding, `fraud-decision` broadcasts every scored decision via a Redis Pub/Sub channel (`fraud-decisions`). The `transaction-api` fans this out to browsers via WebSockets (`ws://localhost:8000/ws/decisions`). *Note: Pub/Sub is for live convenience; the durable system of record remains PostgreSQL and Redis Keys.*

---

## ⚡ Benchmarks

*Tested simulating real-world concurrent traffic (300 transactions, concurrency 20, single-node Apple Silicon).*

| Metric | p50 | p95 | p99 |
| --- | --- | --- | --- |
| **Ingest Latency** (`POST /transactions`) | 37.5ms | 117.7ms | 190.7ms |
| **End-to-End Detection Latency** | 505ms | 781ms | **798ms** |

**Throughput:** 380.8 transactions/sec. 100% of pipeline async hops (Kafka → scorer → Redis features → ML inference → decision → cache) complete in under 800ms.

---

## 💻 Running Locally (Docker Compose)

```bash
# 1. Boot infrastructure and create Kafka topics
docker compose up -d --build
./scripts/create_topics.sh

# 2. Generate labeled synthetic transactions
pip install httpx
python scripts/generate_synthetic_transactions.py --transactions 3000

# 3. Train the first fraud model
docker compose run --rm fraud-scorer python -m app.train

# 4. Ingest a transaction
curl -s -X POST localhost:8000/transactions \
  -H 'content-type: application/json' \
  -d '{"user_id":"user-1","card_id":"card-1-a","amount":45.20,"merchant_category":"grocery","country":"US","home_country":"US"}'

# 5. Poll for the async decision
curl -s localhost:8000/transactions/<transaction_id>/decision | jq

```

* **Dashboards:** Access Swagger UI at `localhost:8000/docs`. Access Grafana at `localhost:3001` (admin/admin) to view the auto-provisioned "Fraud Detection Pipeline Overview".

---

## ☁️ Kubernetes & AWS EKS Deployment

To deploy to any Kubernetes cluster (minikube, kind, or EKS):

```bash
kubectl apply -f infra/k8s/00-namespace.yaml
kubectl create configmap postgres-init-sql \
  --from-file=infra/sql/init.sql \
  -n fraud-detection --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/

```

**Production Infrastructure Notes (AWS):**

* **Databases:** Swap the in-cluster PostgreSQL/Redis Deployments for **Amazon RDS** and **ElastiCache**.
* **Event Bus:** Use the Strimzi Operator for production Kafka deployment.
* **Storage:** Model artifacts require a `ReadWriteMany` PVC (provisioned via `aws-efs-csi-driver`).
* **Autoscaling:** `fraud-scorer` can be scaled based on Kafka Consumer Lag using **KEDA** (already scraped via `kafka-exporter`).

---

## 🧪 Testing

```bash
pip install -r services/fraud-scorer/requirements.txt pytest
pytest tests/

```

The test suite validates ML classifier separation of fraud patterns vs. normal traffic, heuristic fallback behavior, and component integration. CI/CD runs these tests, Docker builds, and manifest linting via GitHub Actions on every push.

---

*For a deeper dive into architectural trade-offs (e.g., why Kafka over REST, why Redis Pub/Sub), see [TECHNICAL_DECISIONS.md](https://www.google.com/search?q=TECHNICAL_DECISIONS.md).*

---
