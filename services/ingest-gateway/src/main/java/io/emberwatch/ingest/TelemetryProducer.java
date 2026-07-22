package io.emberwatch.ingest;

import io.emberwatch.events.TelemetryEvent;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;

@Component
public class TelemetryProducer {

  private static final String TOPIC = "telemetry";

  private final KafkaTemplate<String, TelemetryEvent> kafkaTemplate;

  public TelemetryProducer(KafkaProperties kafkaProperties) {
    ProducerFactory<String, TelemetryEvent> producerFactory =
        new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties());
    this.kafkaTemplate = new KafkaTemplate<>(producerFactory);
  }

  public void send(TelemetryEvent event) {
    kafkaTemplate.send(TOPIC, event.getDeviceId().toString(), event);
  }
}
