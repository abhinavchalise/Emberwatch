package io.emberwatch.ingest;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.UUID;
import org.eclipse.paho.mqttv5.client.IMqttMessageListener;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class MqttTelemetrySubscriber {

  private static final Logger log = LoggerFactory.getLogger(MqttTelemetrySubscriber.class);
  private static final String TOPIC_FILTER = "emberwatch/telemetry/+";

  private final MqttProperties properties;
  private MqttClient client;

  public MqttTelemetrySubscriber(MqttProperties properties) {
    this.properties = properties;
  }

  @PostConstruct
  void connectAndSubscribe() throws MqttException {
    client = new MqttClient(properties.uri(), "ingest-gateway-" + UUID.randomUUID(), new MemoryPersistence());
    client.connect(new MqttConnectionOptions());
    client.subscribe(
        new MqttSubscription[] {new MqttSubscription(TOPIC_FILTER, 1)},
        new IMqttMessageListener[] {this::onMessage});
    log.info("Subscribed to {} on {}", TOPIC_FILTER, properties.uri());
  }

  private void onMessage(String topic, MqttMessage message) {
    String deviceId = topic.substring(topic.lastIndexOf('/') + 1);
    log.info("Received {} bytes of telemetry from device {}", message.getPayload().length, deviceId);
  }

  @PreDestroy
  void disconnect() throws MqttException {
    if (client != null && client.isConnected()) {
      client.disconnect();
    }
  }
}
