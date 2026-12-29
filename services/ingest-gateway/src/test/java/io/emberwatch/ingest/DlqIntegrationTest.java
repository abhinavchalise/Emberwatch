package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest
@Testcontainers
class DlqIntegrationTest {

  private static final String DLQ_TOPIC = "telemetry.dlq";

  @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.1");

  @Container
  static final GenericContainer<?> mosquitto =
      new GenericContainer<>("eclipse-mosquitto:2")
          .withCommand("mosquitto", "-c", "/mosquitto-no-auth.conf")
          .withExposedPorts(1883);

  @DynamicPropertySource
  static void connectionProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    registry.add("mqtt.uri", DlqIntegrationTest::mqttUri);
  }

  @BeforeAll
  static void createDlqTopic() throws Exception {
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
      admin.createTopics(List.of(new NewTopic(DLQ_TOPIC, 1, (short) 1))).all().get();
    }
  }

  @Test
  void garbagePayloadLandsRawInDlqWithErrorHeader() throws Exception {
    byte[] garbage = "not json {".getBytes(StandardCharsets.UTF_8);

    MqttClient publisher = new MqttClient(mqttUri(), "dlq-test-publisher", new MemoryPersistence());
    publisher.connect();
    publisher.publish("emberwatch/telemetry/printer-01", garbage, 1, false);
    publisher.disconnect();
    publisher.close();

    try (KafkaConsumer<String, byte[]> consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-integration-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
            new StringDeserializer(),
            new ByteArrayDeserializer())) {
      consumer.subscribe(List.of(DLQ_TOPIC));
      ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(30));

      assertThat(records.count()).isEqualTo(1);
      ConsumerRecord<String, byte[]> record = records.iterator().next();
      assertThat(record.key()).isEqualTo("printer-01");
      assertThat(record.value()).isEqualTo(garbage);
      Header error = record.headers().lastHeader("x-error");
      assertThat(error).isNotNull();
      assertThat(new String(error.value(), StandardCharsets.UTF_8)).contains("Invalid JSON");
    }
  }

  private static String mqttUri() {
    return "tcp://" + mosquitto.getHost() + ":" + mosquitto.getMappedPort(1883);
  }
}
