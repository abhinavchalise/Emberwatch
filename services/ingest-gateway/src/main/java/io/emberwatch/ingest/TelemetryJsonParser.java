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
          .setPressureHpa(requiredDouble(json, "pressureHpa"))
          .setVocOhms(requiredLong(json, "vocOhms"))
          .setPm1(nullableInt(json, "pm1"))
          .setPm25(nullableInt(json, "pm2_5"))
          .setPm10(nullableInt(json, "pm10"))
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
    if (!node.isNumber()) {
      throw new IllegalArgumentException(field + " must be numeric");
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

  private static Integer nullableInt(JsonNode json, String field) {
    JsonNode node = json.get(field);
    if (node == null || node.isNull()) {
      return null;
    }
    if (!node.isNumber()) {
      throw new IllegalArgumentException(field + " must be numeric");
    }
    return node.intValue();
  }
}
