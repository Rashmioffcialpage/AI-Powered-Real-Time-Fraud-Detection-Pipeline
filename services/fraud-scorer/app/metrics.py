from prometheus_client import Counter, Gauge, Histogram

TRANSACTIONS_CONSUMED = Counter(
    "transactions_consumed_total", "Number of transactions consumed from Kafka", ["outcome"]
)
TRANSACTIONS_FAILED = Counter(
    "transactions_failed_total", "Number of transactions that exhausted retries and went to DLQ"
)
PROCESSING_LATENCY = Histogram(
    "transaction_processing_latency_seconds", "Time to feature-engineer + score one transaction"
)
FRAUD_SCORE = Histogram(
    "fraud_score", "Distribution of fraud scores produced", buckets=[0.1 * i for i in range(11)]
)
MODEL_TRAINED_AT = Gauge("fraud_model_trained_at_seconds", "Unix timestamp model was trained")
MODEL_AUC = Gauge("fraud_model_auc", "ROC AUC of the last trained model on its holdout split")
