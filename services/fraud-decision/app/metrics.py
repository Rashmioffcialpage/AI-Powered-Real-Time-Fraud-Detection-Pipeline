from prometheus_client import Counter, Gauge, Histogram

SCORES_PROCESSED = Counter(
    "fraud_scores_processed_total", "Number of fraud scores processed", ["outcome"]
)
ALERTS_RAISED = Counter("fraud_alerts_raised_total", "Number of fraud alerts raised")
DECISION_LATENCY = Histogram("fraud_decision_latency_seconds", "Time to process one fraud score")
FRAUD_RATE = Gauge(
    "fraud_rate_ratio", "Rolling ratio of alerted transactions to total scored (last N)"
)
