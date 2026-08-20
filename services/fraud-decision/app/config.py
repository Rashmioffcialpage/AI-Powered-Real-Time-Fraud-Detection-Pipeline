import os


class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "fraud-decision")
    database_url: str = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud")
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    alert_threshold: float = float(os.getenv("ALERT_THRESHOLD", "0.75"))
    decision_cache_ttl_seconds: int = int(os.getenv("DECISION_CACHE_TTL_SECONDS", "3600"))


settings = Settings()

TOPIC_FRAUD_SCORES = "fraud-scores"
TOPIC_FRAUD_ALERTS = "fraud-alerts"
TOPIC_MODEL_EVENTS = "model-events"
DEAD_LETTER_TOPIC = "fraud-decision-dlq"

# Redis Pub/Sub channel fraud-decision publishes every scored decision to,
# so transaction-api can push live updates over WebSocket instead of
# clients polling GET /transactions/{id}/decision.
DECISIONS_CHANNEL = "fraud-decisions"
