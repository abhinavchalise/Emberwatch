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
    requireWithin(violations, "pressureHpa", event.getPressureHpa(), 300, 1100);
    requireNonNegative(violations, "seq", event.getSeq());
    requireNonNegative(violations, "vocOhms", event.getVocOhms());
    return violations;
  }

  private static void requireWithin(
      List<String> violations, String field, Double value, double min, double max) {
    if (value != null && (value < min || value > max)) {
      violations.add(field + " " + value + " outside " + min + ".." + max);
    }
  }

  private static void requireNonNegative(List<String> violations, String field, Number value) {
    if (value != null && value.longValue() < 0) {
      violations.add(field + " " + value + " is negative");
    }
  }
}
