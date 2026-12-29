package io.emberwatch.ingest;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;

@Component
public class DlqProducer {

  private static final String TOPIC = "telemetry.dlq";
  private static final String ERROR_HEADER = "x-error";

  private final KafkaTemplate<String, byte[]> kafkaTemplate;

  public DlqProducer(KafkaProperties kafkaProperties) {
    ProducerFactory<String, byte[]> producerFactory =
        new DefaultKafkaProducerFactory<>(
            kafkaProperties.buildProducerProperties(),
            new StringSerializer(),
            new ByteArraySerializer());
    this.kafkaTemplate = new KafkaTemplate<>(producerFactory);
  }

  public void send(String deviceId, byte[] raw, String error) {
    ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, deviceId, raw);
    record.headers().add(ERROR_HEADER, error.getBytes(StandardCharsets.UTF_8));
    kafkaTemplate.send(record);
  }
}
