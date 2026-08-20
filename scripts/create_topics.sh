#!/usr/bin/env bash
# Creates the platform's Kafka topics. Run after `docker compose up -d kafka`.
set -euo pipefail

TOPICS=(
  "transactions:3:1"
  "fraud-scores:3:1"
  "fraud-alerts:3:1"
  "model-events:1:1"
  "fraud-scorer-dlq:1:1"
  "fraud-decision-dlq:1:1"
)

for entry in "${TOPICS[@]}"; do
  IFS=':' read -r name partitions replication <<< "$entry"
  echo "Creating topic: $name (partitions=$partitions, replication=$replication)"
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor "$replication"
done

echo "Topics:"
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
