package io.emberwatch.ingest;

import io.emberwatch.events.TelemetryEvent;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
public class TelemetryValidator {

  public List<String> check(TelemetryEvent event) {
    List<String> violations = new ArrayList<>();
    requireWithin(violations, "tempC", event.getTempC(), -40, 120);
    requireWithin(violations, "humidityPct", event.getHumidityPct(), 0, 100);
    requireNonNegative(violations, "seq", event.getSeq());
    requireNonNegative(violations, "vocOhms", event.getVocOhms());
    requireNonNegative(violations, "pm1", event.getPm1());
    requireNonNegative(violations, "pm2_5", event.getPm25());
    requireNonNegative(violations, "pm10", event.getPm10());
    return violations;
  }

  private static void requireWithin(
      List<String> violations, String field, double value, double min, double max) {
    if (value < min || value > max) {
      violations.add(field + " " + value + " outside " + min + ".." + max);
    }
  }

  private static void requireNonNegative(List<String> violations, String field, Number value) {
    if (value != null && value.longValue() < 0) {
      violations.add(field + " " + value + " is negative");
    }
  }
}
