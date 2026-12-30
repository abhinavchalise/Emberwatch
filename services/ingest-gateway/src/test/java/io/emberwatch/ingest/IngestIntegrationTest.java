package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.emberwatch.events.TelemetryEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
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
class IngestIntegrationTest {

  private static final String TELEMETRY_TOPIC = "telemetry";
  private static final String DLQ_TOPIC = "telemetry.dlq";
  private static final String REGISTRY_URL = "mock://ingest-it";
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);

  @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.1");

  @Container
  static final GenericContainer<?> mosquitto =
      new GenericContainer<>("eclipse-mosquitto:2")
          .withCommand("mosquitto", "-c", "/mosquitto-no-auth.conf")
          .withExposedPorts(1883);

  @DynamicPropertySource
  static void connectionProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    registry.add("spring.kafka.producer.properties.schema.registry.url", () -> REGISTRY_URL);
    registry.add("mqtt.uri", IngestIntegrationTest::mqttUri);
  }

  @BeforeAll
  static void createTopics() throws Exception {
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
      admin
          .createTopics(
              List.of(
                  new NewTopic(TELEMETRY_TOPIC, 1, (short) 1),
                  new NewTopic(DLQ_TOPIC, 1, (short) 1)))
          .all()
          .get();
    }
  }

  @Test
  void validReadingLandsOnTelemetryAsAvro() throws Exception {
    publish(
        "emberwatch/telemetry/printer-01",
        "{\"seq\":7,\"tempC\":41.2,\"humidityPct\":33.5,\"pressureHpa\":1012.9,"
            + "\"vocOhms\":118000,\"firmwareVersion\":\"0.1.0\"}");

    var avroDeserializer = new KafkaAvroDeserializer();
    avroDeserializer.configure(
        Map.of("schema.registry.url", REGISTRY_URL, "specific.avro.reader", true), false);
    var record = readByKey(TELEMETRY_TOPIC, "printer-01", avroDeserializer);

    assertThat(record.value())
        .isInstanceOfSatisfying(
            TelemetryEvent.class,
            event -> {
              assertThat(event.getDeviceId()).hasToString("printer-01");
              assertThat(event.getSeq()).isEqualTo(7L);
              assertThat(event.getTempC()).isEqualTo(41.2);
            });
  }

  @Test
  void garbagePayloadLandsRawInDlqWithErrorHeader() throws Exception {
    publish("emberwatch/telemetry/printer-01", "not json {");

    var record = readByKey(DLQ_TOPIC, "printer-01", new ByteArrayDeserializer());

    assertThat(record.value()).asString(StandardCharsets.UTF_8).isEqualTo("not json {");
    assertThat(errorHeader(record)).contains("Invalid JSON");
  }

  @Test
  void readingWithoutDeviceIdLandsInDlq() throws Exception {
    publish("emberwatch/telemetry/", "{}");

    var record = readByKey(DLQ_TOPIC, "", new ByteArrayDeserializer());

    assertThat(record.value()).asString(StandardCharsets.UTF_8).isEqualTo("{}");
    assertThat(errorHeader(record)).isEqualTo("missing device id");
  }

  private static void publish(String topic, String payload) throws Exception {
    MqttClient publisher =
        new MqttClient(mqttUri(), "ingest-test-publisher", new MemoryPersistence());
    publisher.connect();
    publisher.publish(topic, payload.getBytes(StandardCharsets.UTF_8), 1, false);
    publisher.disconnect();
    publisher.close();
  }

  private static <V> ConsumerRecord<String, V> readByKey(
      String topic, String key, Deserializer<V> valueDeserializer) {
    try (KafkaConsumer<String, V> consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"),
            new StringDeserializer(),
            valueDeserializer)) {
      consumer.assign(List.of(new TopicPartition(topic, 0)));
      long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
      while (System.nanoTime() < deadline) {
        for (ConsumerRecord<String, V> record : consumer.poll(Duration.ofSeconds(1))) {
          if (key.equals(record.key())) {
            return record;
          }
        }
      }
    }
    throw new AssertionError("No record with key '" + key + "' on " + topic);
  }

  private static String errorHeader(ConsumerRecord<?, ?> record) {
    return new String(record.headers().lastHeader("x-error").value(), StandardCharsets.UTF_8);
  }

  private static String mqttUri() {
    return "tcp://" + mosquitto.getHost() + ":" + mosquitto.getMappedPort(1883);
  }
}
