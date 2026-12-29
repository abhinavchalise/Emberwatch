#!/usr/bin/env bash
set -euo pipefail

device_id="${1:-printer-01}"
interval_sec="${2:-2}"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compose_file="${script_dir}/../docker-compose.yml"

seq=0
while true; do
  seq=$((seq + 1))
  payload="$(awk -v seed="${RANDOM}" -v device="${device_id}" -v seq="${seq}" 'BEGIN {
    srand(seed)
    printf "{\"deviceId\":\"%s\",\"seq\":%d,\"tempC\":%.2f,\"humidityPct\":%.1f,", device, seq, 40 + rand() * 3 - 1.5, 30 + rand() * 4 - 2
    printf "\"pressureHpa\":%.1f,\"vocOhms\":%d,\"firmwareVersion\":\"dev-publisher\"}", 1013 + rand() * 2 - 1, 120000 + int(rand() * 6000) - 3000
  }')"
  docker compose -f "${compose_file}" exec -T mosquitto \
    mosquitto_pub -t "emberwatch/telemetry/${device_id}" -q 1 -m "${payload}"
  echo "${payload}"
  sleep "${interval_sec}"
done
