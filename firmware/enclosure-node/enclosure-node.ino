#include <ArduinoJson.h>
#include <ArduinoMqttClient.h>
#include <DHT.h>
#include <WiFiS3.h>

#include "config.h"
#include "secrets.h"

WiFiClient wifiClient;
MqttClient mqttClient(wifiClient);
DHT dht(DHT_PIN, DHT_TYPE);

unsigned long lastSampleMs = 0;
unsigned long seq = 0;

void setup() {
  Serial.begin(115200);
  dht.begin();
  mqttClient.setId(DEVICE_ID);
}

void loop() {
  mqttClient.poll();
  if (millis() - lastSampleMs < SAMPLE_INTERVAL_MS) {
    return;
  }
  lastSampleMs = millis();
  connectWifi();
  connectMqtt();
  publishReading();
}

void connectWifi() {
  if (WiFi.status() == WL_CONNECTED) {
    return;
  }
  Serial.println("WiFi: connecting");
  if (WiFi.begin(WIFI_SSID, WIFI_PASSWORD) == WL_CONNECTED) {
    Serial.println("WiFi: connected");
  }
}

void connectMqtt() {
  if (WiFi.status() != WL_CONNECTED || mqttClient.connected()) {
    return;
  }
  if (mqttClient.connect(MQTT_HOST, MQTT_PORT)) {
    Serial.println("MQTT: connected");
  } else {
    Serial.print("MQTT: connect failed, error ");
    Serial.println(mqttClient.connectError());
  }
}

void publishReading() {
  // Counts every attempt, so a reading that never arrives shows up as a gap.
  seq++;

  JsonDocument reading;
  reading["deviceId"] = DEVICE_ID;
  reading["seq"] = seq;
  // Forced: the DHT library repeats its last value when asked again within 2 s.
  // A failed read is NaN, sent as null so the gateway sees the fault.
  reading["tempC"] = dht.readTemperature(false, true);
  reading["humidityPct"] = dht.readHumidity();
  reading["firmwareVersion"] = FIRMWARE_VERSION;

  const bool retain = false;
  const uint8_t qos = 1;
  mqttClient.beginMessage(MQTT_TOPIC, retain, qos);
  serializeJson(reading, mqttClient);
  const bool acknowledged = mqttClient.endMessage();

  serializeJson(reading, Serial);
  Serial.println(acknowledged ? "" : " NOT DELIVERED");
}
