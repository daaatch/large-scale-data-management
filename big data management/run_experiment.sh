#!/usr/bin/env bash
set -euo pipefail

DATA_FILE="${1:-data/firms_1m.csv}"
LIMIT="${2:-10000}"          # Default 10,000 for smoke test; pass 0 for full file
PARTITIONS="${3:-1}"         # 1 for C1, 3 for C2/C3/C4
REPLICATION="${4:-1}"        # 1 for C1/C2/C4, 3 for C3

echo "=== 1. Starting Docker stack ==="
docker compose up -d

echo "=== 2. Waiting for Kafka Connect REST API ==="
until curl -sf http://localhost:8083/connectors >/dev/null; do
  sleep 2
done

echo "=== 3. Creating MinIO bucket (firms-data) ==="
NET_NAME=$(docker inspect minio --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}')
docker run --rm --network "$NET_NAME" --entrypoint /bin/sh minio/mc \
  -c "mc alias set local http://minio:9000 admin password123 && mc mb -p local/firms-data && mc rm --recursive --force local/firms-data/firms-detections || true"

echo "=== 4. Creating Kafka topic firms-detections (P=$PARTITIONS, RF=$REPLICATION) ==="
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 \
  --create --if-not-exists \
  --topic firms-detections \
  --partitions "$PARTITIONS" \
  --replication-factor "$REPLICATION"

echo "=== 5. Registering Aiven S3 Sink Connector ==="
curl -sf -X DELETE http://localhost:8083/connectors/firms-s3-sink >/dev/null || true
curl -sf -X POST -H "Content-Type: application/json" \
  --data @s3-sink-config.json \
  http://localhost:8083/connectors | jq . || true

echo "=== 6. Running Producer (file=$DATA_FILE, limit=$LIMIT) ==="
T_INGEST_START=$(date +%s.%N)
python3 producer.py --file "$DATA_FILE" --limit "$LIMIT"

echo "=== 7. Waiting for Kafka Connect sink lag to reach 0 ==="
while true; do
  LAG=$(docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka-1:29092 \
    --describe --group connect-firms-s3-sink 2>/dev/null \
    | awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum+=$6} END {print sum+0}')
  echo "  Current sink lag: $LAG"
  if [ "$LAG" -eq 0 ]; then
    sleep 6  # Allow final offset.flush.interval.ms (5000ms) commit to MinIO
    break
  fi
  sleep 2
done
T_INGEST_END=$(date +%s.%N)
echo "END_TO_END_INGESTION_TIME=$(awk "BEGIN {printf \"%.2f\", $T_INGEST_END - $T_INGEST_START}")s"

echo "=== 8. Running Spark Batch Analysis ==="
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark/extra-jars/hadoop-aws-3.3.4.jar,/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar \
  --executor-memory 1024m \
  --total-executor-cores 2 \
  /opt/spark/work-dir/batch_analysis.py
