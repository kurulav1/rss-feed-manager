cat > kafka_status.sh <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
docker compose exec kafka bash -lc '/opt/bitnami/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status'
docker compose exec kafka bash -lc '/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list'
docker compose exec kafka bash -lc '/opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list'
docker compose exec kafka bash -lc '/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic fetch_feed || true'
docker compose exec kafka bash -lc '/opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group rss-fetcher --describe || true'
EOF
chmod +x kafka_status.sh
./kafka_status.sh
