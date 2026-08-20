import os


class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")


settings = Settings()

TOPIC_TRANSACTIONS = "transactions"

# Must match fraud-decision's DECISIONS_CHANNEL — the Redis Pub/Sub channel
# fraud-decision broadcasts every scored decision to.
DECISIONS_CHANNEL = "fraud-decisions"
