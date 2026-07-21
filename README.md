# Emberwatch
Kafka-based safety platform that monitors a 3D-printer enclosure, detects thermal/air-quality anomalies, and controls an exhaust fan closed-loop

## Quickstart

    docker compose -f infra/docker-compose.yml up -d
    docker compose -f infra/docker-compose.yml ps

Brings up Kafka, Schema Registry, Mosquitto, and Postgres for local development.
