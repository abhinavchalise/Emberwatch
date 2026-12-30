package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import io.emberwatch.events.TelemetryEvent;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class TelemetryValidatorTest {

  private final TelemetryValidator validator = new TelemetryValidator();

  @Test
  void acceptsReadingWithinRanges() {
    assertThat(validator.check(reading(1, 40.0, 30.0, 1013.0))).isEmpty();
  }

  @Test
  void acceptsReadingWithoutPressureOrGas() {
    TelemetryEvent reading = reading(1, 40.0, 30.0, 1013.0);
    reading.setPressureHpa(null);
    reading.setVocOhms(null);

    assertThat(validator.check(reading)).isEmpty();
  }

  @Test
  void reportsEveryViolationInOneReading() {
    assertThat(validator.check(reading(-1, 150.0, 101.0, -5.0)))
        .containsExactly(
            "tempC 150.0 outside -40.0..120.0",
            "humidityPct 101.0 outside 0.0..100.0",
            "pressureHpa -5.0 outside 300.0..1100.0",
            "seq -1 is negative");
  }

  private static TelemetryEvent reading(
      long seq, double tempC, double humidityPct, double pressureHpa) {
    return TelemetryEvent.newBuilder()
        .setDeviceId("printer-01")
        .setTs(Instant.now())
        .setSeq(seq)
        .setTempC(tempC)
        .setHumidityPct(humidityPct)
        .setPressureHpa(pressureHpa)
        .setVocOhms(120000L)
        .setFirmwareVersion("0.1.0")
        .build();
  }
}
