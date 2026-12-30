package io.emberwatch.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.emberwatch.events.TelemetryEvent;
import java.io.IOException;
import java.time.Instant;
import org.springframework.stereotype.Component;

@Component
public class TelemetryJsonParser {

  private final ObjectMapper objectMapper;

  public TelemetryJsonParser(ObjectMapper objectMapper) {
    this.objectMapper = objectMapper;
  }

  public TelemetryEvent parse(String deviceId, byte[] payload) throws MalformedTelemetryException {
    JsonNode json = readTree(deviceId, payload);
    try {
      return TelemetryEvent.newBuilder()
          .setDeviceId(deviceId)
          .setTs(Instant.now())
          .setSeq(requiredLong(json, "seq"))
          .setTempC(requiredDouble(json, "tempC"))
          .setHumidityPct(requiredDouble(json, "humidityPct"))
          // Absent = no such sensor. Present but null = a failed read, which must reach the DLQ.
          .setPressureHpa(json.has("pressureHpa") ? requiredDouble(json, "pressureHpa") : null)
          .setVocOhms(json.has("vocOhms") ? requiredLong(json, "vocOhms") : null)
          .setFirmwareVersion(requiredText(json, "firmwareVersion"))
          .build();
    } catch (IllegalArgumentException e) {
      throw new MalformedTelemetryException("Invalid telemetry payload for device " + deviceId, e);
    }
  }

  private JsonNode readTree(String deviceId, byte[] payload) throws MalformedTelemetryException {
    try {
      return objectMapper.readTree(payload);
    } catch (IOException e) {
      throw new MalformedTelemetryException("Invalid JSON for device " + deviceId, e);
    }
  }

  private static long requiredLong(JsonNode json, String field) {
    JsonNode node = json.required(field);
    if (!node.isIntegralNumber() || !node.canConvertToLong()) {
      throw new IllegalArgumentException(field + " must be a 64-bit integer");
    }
    return node.longValue();
  }

  private static double requiredDouble(JsonNode json, String field) {
    JsonNode node = json.required(field);
    if (!node.isNumber()) {
      throw new IllegalArgumentException(field + " must be numeric");
    }
    return node.doubleValue();
  }

  private static String requiredText(JsonNode json, String field) {
    JsonNode node = json.required(field);
    if (!node.isTextual()) {
      throw new IllegalArgumentException(field + " must be a string");
    }
    return node.textValue();
  }
}
