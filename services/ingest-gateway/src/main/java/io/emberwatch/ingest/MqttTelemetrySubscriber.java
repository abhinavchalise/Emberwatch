package io.emberwatch.ingest;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.UUID;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class MqttTelemetrySubscriber implements MqttCallback {

  private static final Logger log = LoggerFactory.getLogger(MqttTelemetrySubscriber.class);
  private static final String TOPIC_FILTER = "emberwatch/telemetry/+";
  private static final int MAX_RECONNECT_DELAY_MS = 60_000;

  private final MqttProperties properties;
  private final MqttToKafkaBridge bridge;
  private MqttClient client;

  public MqttTelemetrySubscriber(MqttProperties properties, MqttToKafkaBridge bridge) {
    this.properties = properties;
    this.bridge = bridge;
  }

  @PostConstruct
  void connectAndSubscribe() throws MqttException {
    client =
        new MqttClient(
            properties.uri(), "ingest-gateway-" + UUID.randomUUID(), new MemoryPersistence());
    client.setCallback(this);
    MqttConnectionOptions options = new MqttConnectionOptions();
    options.setAutomaticReconnect(true);
    options.setMaxReconnectDelay(MAX_RECONNECT_DELAY_MS);
    client.connect(options);
    subscribe();
  }

  private void subscribe() throws MqttException {
    client.subscribe(TOPIC_FILTER, 1);
    log.info("Subscribed to {} on {}", TOPIC_FILTER, properties.uri());
  }

  @Override
  public void messageArrived(String topic, MqttMessage message) {
    try {
      bridge.onMessage(topic, message.getPayload());
    } catch (RuntimeException e) {
      // Paho swallows anything thrown here, so an unlogged failure is a silently lost reading.
      log.error("Dropped a reading from {}", topic, e);
    }
  }

  @Override
  public void connectComplete(boolean reconnect, String serverURI) {
    if (!reconnect) {
      return;
    }
    try {
      subscribe();
    } catch (MqttException e) {
      log.error("Resubscribe to {} after reconnect failed", TOPIC_FILTER, e);
    }
  }

  @Override
  public void disconnected(MqttDisconnectResponse disconnectResponse) {
    log.warn("Lost connection to {}: {}", properties.uri(), disconnectResponse);
  }

  @Override
  public void mqttErrorOccurred(MqttException exception) {}

  @Override
  public void deliveryComplete(IMqttToken token) {}

  @Override
  public void authPacketArrived(
      int reasonCode, org.eclipse.paho.mqttv5.common.packet.MqttProperties authProperties) {}

  @PreDestroy
  void disconnect() throws MqttException {
    if (client != null && client.isConnected()) {
      client.disconnect();
    }
  }
}
