package io.emberwatch.contracts;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.emberwatch.events.AlertEvent;
import io.emberwatch.events.TelemetryEvent;
import java.util.Map;
import org.apache.avro.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SchemaCompatibilityTest {

  private static final ObjectMapper objectMapper = new ObjectMapper();

  private SchemaRegistryClient registryClient;

  private static Map<String, Schema> currentSchemas() {
    return Map.of(
        "telemetry-value", TelemetryEvent.getClassSchema(),
        "alerts-value", AlertEvent.getClassSchema());
  }

  @BeforeEach
  void registerCurrentSchemasUnderBackwardCompatibility() throws Exception {
    registryClient = new MockSchemaRegistryClient();
    for (var subjectAndSchema : currentSchemas().entrySet()) {
      registryClient.updateCompatibility(subjectAndSchema.getKey(), "BACKWARD");
      registryClient.register(
          subjectAndSchema.getKey(), new AvroSchema(subjectAndSchema.getValue()));
    }
  }

  @Test
  void allSubjectsRegisterExactlyOneVersion() throws Exception {
    for (var subject : currentSchemas().keySet()) {
      assertEquals(1, registryClient.getAllVersions(subject).size(), subject);
    }
  }

  @Test
  void currentTelemetrySchemaReadsReadingsWrittenWithV1() throws Exception {
    Schema v1;
    try (var schemaFile = getClass().getResourceAsStream("/history/TelemetryEvent-v1.avsc")) {
      v1 = new Schema.Parser().parse(schemaFile);
    }
    var v1Registry = new MockSchemaRegistryClient();
    v1Registry.updateCompatibility("telemetry-value", "BACKWARD");
    v1Registry.register("telemetry-value", new AvroSchema(v1));

    assertTrue(
        v1Registry.testCompatibility(
            "telemetry-value", new AvroSchema(TelemetryEvent.getClassSchema())));
  }

  @Test
  void addingNullableFieldWithDefaultStaysBackwardCompatible() throws Exception {
    Schema evolved =
        withExtraTelemetryField(
            "{ \"name\": \"rssiDbm\", \"type\": [\"null\", \"int\"], \"default\": null }");

    assertTrue(registryClient.testCompatibility("telemetry-value", new AvroSchema(evolved)));
  }

  @Test
  void addingRequiredFieldWithoutDefaultBreaksBackwardCompatibility() throws Exception {
    Schema evolved = withExtraTelemetryField("{ \"name\": \"rssiDbm\", \"type\": \"int\" }");

    assertFalse(registryClient.testCompatibility("telemetry-value", new AvroSchema(evolved)));
  }

  private static Schema withExtraTelemetryField(String fieldJson) throws Exception {
    ObjectNode schemaNode =
        (ObjectNode) objectMapper.readTree(TelemetryEvent.getClassSchema().toString());
    ArrayNode fields = (ArrayNode) schemaNode.get("fields");
    fields.add(objectMapper.readTree(fieldJson));
    return new Schema.Parser().parse(schemaNode.toString());
  }
}
