package io.emberwatch.ingest;

import io.emberwatch.events.TelemetryEvent;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class MqttToKafkaBridge {

  private static final Logger log = LoggerFactory.getLogger(MqttToKafkaBridge.class);

  private final TelemetryJsonParser parser;
  private final TelemetryValidator validator;
  private final TelemetryProducer producer;
  private final DlqProducer dlqProducer;

  public MqttToKafkaBridge(
      TelemetryJsonParser parser,
      TelemetryValidator validator,
      TelemetryProducer producer,
      DlqProducer dlqProducer) {
    this.parser = parser;
    this.validator = validator;
    this.producer = producer;
    this.dlqProducer = dlqProducer;
  }

  public void onMessage(String topic, byte[] payload) {
    String deviceId = topic.substring(topic.lastIndexOf('/') + 1);
    if (deviceId.isBlank()) {
      quarantine(deviceId, payload, "missing device id");
      return;
    }
    TelemetryEvent event;
    try {
      event = parser.parse(deviceId, payload);
    } catch (MalformedTelemetryException e) {
      quarantine(deviceId, payload, e.getMessage() + ": " + e.getCause().getMessage());
      return;
    }
    List<String> violations = validator.check(event);
    if (violations.isEmpty()) {
      producer.send(event);
    } else {
      quarantine(deviceId, payload, String.join("; ", violations));
    }
  }

  private void quarantine(String deviceId, byte[] payload, String error) {
    log.warn("Quarantined telemetry from device {} to DLQ: {}", deviceId, error);
    dlqProducer.send(deviceId, payload, error);
  }
}
