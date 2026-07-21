set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compose_file="${script_dir}/../docker-compose.yml"

kafka_topics() {
  docker compose -f "${compose_file}" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 "$@"
}

create_topic() {
  local topic="$1" partitions="$2" retention_ms="$3"
  kafka_topics --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --config "retention.ms=${retention_ms}" \
    --config cleanup.policy=delete
}

seven_days_ms=604800000
thirty_days_ms=2592000000
fourteen_days_ms=1209600000

create_topic telemetry 6 "${seven_days_ms}"
create_topic alerts 3 "${thirty_days_ms}"
create_topic commands 3 "${thirty_days_ms}"
create_topic actuation 3 "${thirty_days_ms}"
create_topic telemetry.dlq 1 "${fourteen_days_ms}"
