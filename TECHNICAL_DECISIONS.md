# Technical Decisions

Architecture decision records for the choices in this pipeline that had a
real alternative — not a changelog, a record of *why*, for anyone
(including future me) evaluating whether they still hold.

---

## 1. Kafka as the backbone, not direct service-to-service calls

**Decision:** `transaction-api` never calls `fraud-scorer` or
`fraud-decision` directly. It publishes to Kafka and returns `202` before
scoring happens.

**Why:** Fraud scoring involves a Redis round-trip for velocity features
plus model inference — too slow to hold an HTTP connection open at
ingestion volume, and a slow/down scorer would cascade into ingest
failures under synchronous calls. Kafka decouples ingestion rate from
scoring rate, gives each consumer group its own retry/backoff without
blocking producers, and makes `fraud-scorer`/`fraud-decision` horizontally
scalable by adding consumers rather than load balancers.

**Trade-off accepted:** results aren't available in the same request/response
cycle. Clients poll or, as of the live-updates feature, subscribe over
WebSocket. For a fraud pipeline this is the right trade — a rushed alert
system that occasionally blocks isn't better than a decoupled one with
tens-of-milliseconds added latency.

---

## 2. Training and serving are decoupled processes, not the same code path

**Decision:** `fraud-scorer` never trains in-process. Training
(`app/train.py`) runs as a one-off job or a Kubernetes CronJob, writes a
versioned pickle to a shared volume; every `fraud-scorer` replica polls the
artifact's mtime and hot-reloads.

**Why:** Online/in-process training on live traffic means every replica
would need write access to the same evolving model state — a distributed
consistency problem for no real benefit, since fraud model retraining is
naturally a scheduled batch operation (patterns shift over days, not
seconds). A single writer (the CronJob) avoids concurrent-write races
entirely; stateless scorer replicas are trivially horizontally scalable.

**Trade-off accepted:** a fresh fraud pattern takes until the next training
run to be reflected in the model, not the next request. Mitigated
short-term by the velocity/geography *features* (computed live from Redis,
not from the model) catching obvious bursts immediately regardless of
model freshness.

---

## 3. Rule-based heuristic fallback at cold start

**Decision:** before the first trained model artifact exists,
`fraud-scorer` falls back to `model.heuristic_score` instead of refusing to
score or blocking startup.

**Why:** a new deployment (or a wiped model volume) shouldn't mean fraud
detection is silently off. A crude rules-based score beats no score.

**Trade-off accepted:** heuristic-scored decisions are lower precision than
the trained model. Model version is tagged on every scored event
(`model_version`) specifically so this is observable, not silent —
`fraud_model_*` Prometheus gauges and the `model-events` topic exist to
make "we're running on the heuristic" a visible, alertable state.

---

## 4. Idempotency: `SET NX` guards for Redis, `ON CONFLICT DO NOTHING` for Postgres, not exactly-once Kafka

**Decision:** correctness relies on at-least-once delivery plus idempotent
writes at every consumer, not on Kafka transactions/exactly-once semantics.

**Why:** exactly-once across a multi-hop pipeline (Kafka → Postgres → Redis
→ Kafka again) is achievable but adds meaningful operational complexity
(transactional producers spanning heterogeneous stores isn't what Kafka
EOS actually guarantees). At-least-once + idempotent writes gets the same
observable correctness — a replayed message can't double-insert a Postgres
row (`UNIQUE` + `ON CONFLICT DO NOTHING`) and can't double-count a Redis
velocity counter (`SET NX` guard keyed by `transaction_id`) — with far less
machinery.

**Trade-off accepted:** the `fraud-alerts` Kafka publish itself is
at-least-once, not exactly-once — a retried message can emit one duplicate
alert event downstream. Accepted because alerting is human-reviewed;
documented explicitly in `fraud-decision/app/consumer.py` rather than
silently relied upon.

---

## 5. Redis Pub/Sub for live updates, not a second Kafka consumer group in the API tier

**Decision:** `fraud-decision` broadcasts every scored decision on a Redis
Pub/Sub channel (`fraud-decisions`); `transaction-api` subscribes and fans
that out to WebSocket clients (`/ws/decisions`).

**Alternatives considered:**
- *`transaction-api` consumes `fraud-scores`/`fraud-alerts` directly from
  Kafka.* Rejected — it would need its own consumer group, duplicate the
  alert-threshold logic that already lives in `fraud-decision`, and every
  replica joining the same topic means either fan-out duplication or
  partition-assignment coordination for something that's read-only,
  ephemeral, best-effort data.
- *Server-Sent Events instead of WebSocket.* Viable and simpler
  (HTTP/1.1, no upgrade handshake), but WebSocket was chosen for
  bidirectionality headroom (e.g. client-side filtering/subscriptions
  later) and because the demo dashboard benefits from a persistent
  full-duplex connection pattern that's more broadly reusable.

**Why Pub/Sub specifically:** Redis is already a dependency on the hot
path (velocity features, decision cache) — no new infrastructure. Pub/Sub
has no delivery guarantee, which is *correct* here: the durable record of
a decision is the `decision:{id}` Redis key (TTL'd, read by the polling
endpoint) and the Postgres `fraud_alerts` row. The WebSocket feed is a
real-time convenience layer, not a system of record — if a client is
disconnected when a message is published, it simply misses that one
broadcast and falls back to polling for state, rather than the system
needing replay/backpressure semantics for a nice-to-have feed.

---

## 6. Threshold-based alerting on top of a continuous score, not a binary classifier

**Decision:** `fraud-scorer` emits a continuous probability; `fraud-decision`
applies `ALERT_THRESHOLD` (default `0.75`) as a separate, configurable step.

**Why:** the cost of a false positive (blocking a legitimate purchase) and
a false negative (missing fraud) are business decisions, not ML ones, and
they change independently of the model. Keeping the threshold as
runtime config in a separate service means it can be tuned per
deployment/environment without retraining or redeploying the scorer.

---

## 7. Kubernetes CronJob for training, not a long-running training service

**Decision:** `fraud-training` is a scheduled CronJob, not an
always-on deployment.

**Why:** training is bursty (runs, finishes, sits idle) — a persistent
Deployment would sit idle between runs and complicate reasoning about "is
training currently happening" (multiple replicas of a training Deployment
racing to write the same model artifact is exactly the concurrency problem
decision #2 avoids). A CronJob is a single, scheduled writer by
construction, and idle cost is zero between runs.

---

## 8. HPA on CPU today; documented KEDA path for Kafka-lag-based scaling

**Decision:** current Kubernetes manifests autoscale on CPU. The path to
scale `fraud-scorer` on Kafka consumer lag via KEDA is documented
(`infra/k8s/06-fraud-scorer.yaml`) but not wired up.

**Why:** CPU-based HPA works out of the box with no extra operator and
covers the common case (scoring is CPU-bound per message). Consumer-lag
scaling is the *more correct* signal for a streaming consumer — CPU can
stay low while lag balloons if messages are I/O-bound (Redis round-trips)
— but it requires the KEDA operator, which is a deliberate infra
dependency decision left to the deploying team rather than assumed.
`kafka-exporter` is already deployed and scraped specifically so this is a
`ScaledObject` away, not a re-architecture, when someone opts in.

---

## 9. Demo-grade in-cluster Postgres/Redis/Kafka, not managed services, by default

**Decision:** the Kubernetes manifests run Postgres and Redis as
in-cluster StatefulSets/Deployments and Kafka as a single-broker KRaft
StatefulSet, with the README explicitly recommending RDS/Aurora,
ElastiCache, and the Strimzi operator for production/EKS.

**Why:** the manifests need to run standalone for anyone cloning the repo
without requiring an AWS account or the Strimzi CRDs pre-installed — a
demo environment that only works after provisioning three managed AWS
services isn't a demo, it's a deployment project. The managed-service path
is a substitution at the manifest layer (same Service names, different
backing implementation), not a rewrite, which is why it's documented as a
swap rather than built as a second set of manifests up front (YAGNI until
an actual EKS deployment needs it).
