# Emberwatch

Event-driven safety monitor for a 3D-printer enclosure. Sensor readings travel over MQTT into Kafka, where a stream-processing engine will detect overheating and send alerts.

## Quickstart

    docker compose -f infra/docker-compose.yml up -d
    docker compose -f infra/docker-compose.yml ps

Brings up Kafka, Schema Registry, and Mosquitto for local development.

## Secrets

Create `firmware/enclosure-node/secrets.h` with your own values. Git ignores this file.

    #define WIFI_SSID "your-network"
    #define WIFI_PASSWORD "your-password"
    #define MQTT_HOST "your-computer-ip"
