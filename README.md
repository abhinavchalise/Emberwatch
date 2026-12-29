# Emberwatch

Event-driven safety monitor for a 3D-printer enclosure. Sensor readings travel over MQTT into Kafka, where a stream-processing engine will detect overheating and send alerts.


## Quickstart

    docker compose -f infra/docker-compose.yml up -d
    docker compose -f infra/docker-compose.yml ps

Brings up Kafka, Schema Registry, Mosquitto, and Postgres for local development.
