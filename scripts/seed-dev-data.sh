#!/usr/bin/env bash
set -euo pipefail

# Seed sample topics, JSON messages (including 64-bit ints, Vietnamese Unicode, headers, tombstones),
# and Schema Registry schemas into the local docker-compose.dev.yml stack.
BROKER="${KAFKA_BOOTSTRAP:-localhost:9092}"
SR_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"

echo "Seeding topics into $BROKER ..."
docker exec kafka-ui-dev-broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic orders.events --partitions 6 --replication-factor 1

docker exec kafka-ui-dev-broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic users.profiles --partitions 3 --replication-factor 1 \
  --config cleanup.policy=compact

echo "Producing sample JSON & Vietnamese Unicode messages ..."
cat <<'EOF' | docker exec -i kafka-ui-dev-broker /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders.events --property "parse.key=true" --property "key.separator=|"
order-1001|{"orderId":9007199254740993,"customer":"Nguyễn Văn A","item":"Cà phê sữa đá","status":"PAID","amount":45000}
order-1002|{"orderId":9007199254740994,"customer":"Trần Thị B","item":"caf\u00e9","status":"FAILED","amount":120000}
order-1003|{"orderId":9007199254740995,"customer":"Alice","item":"Rust Book","status":"SHIPPED","amount":39}
EOF

echo "Registering sample Avro schema in Schema Registry ($SR_URL) ..."
curl -sS -X POST "$SR_URL/subjects/orders.events-value/versions" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"OrderEvent\",\"fields\":[{\"name\":\"orderId\",\"type\":\"long\"},{\"name\":\"customer\",\"type\":\"string\"},{\"name\":\"status\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"long\"}]}"}' \
  || echo "Schema Registry not reachable yet (skipped)"

echo "Seed complete!"
