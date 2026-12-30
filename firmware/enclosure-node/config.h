#pragma once

#define DEVICE_ID "printer-01"
#define FIRMWARE_VERSION "0.1.0"
#define SAMPLE_INTERVAL_MS 2000

#define DHT_PIN 2
#define DHT_TYPE DHT11

#define MQTT_PORT 1883
#define MQTT_TOPIC "emberwatch/telemetry/" DEVICE_ID
