import os


class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "fraud-scorer")
    database_url: str = os.getenv("DATABASE_URL", "postgresql://fraud:fraud@localhost:5432/fraud")
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    model_path: str = os.getenv("MODEL_PATH", "/models/fraud_model.pkl")


settings = Settings()

TOPIC_TRANSACTIONS = "transactions"
TOPIC_FRAUD_SCORES = "fraud-scores"
DEAD_LETTER_TOPIC = "fraud-scorer-dlq"
