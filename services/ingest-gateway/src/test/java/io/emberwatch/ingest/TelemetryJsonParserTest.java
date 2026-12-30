package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TelemetryJsonParserTest {

  private final TelemetryJsonParser parser = new TelemetryJsonParser(new ObjectMapper());

  @Test
  void mapsFullPayload() throws MalformedTelemetryException {
    String json =
        "{\"deviceId\":\"sim-01\",\"seq\":7,\"tempC\":41.2,\"humidityPct\":33.5,"
            + "\"pressureHpa\":1012.9,\"vocOhms\":118000,\"firmwareVersion\":\"sim-1.0\"}";

    var event = parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8));

    assertThat(event.getDeviceId()).hasToString("printer-01");
    assertThat(event.getSeq()).isEqualTo(7L);
    assertThat(event.getTempC()).isEqualTo(41.2);
    assertThat(event.getHumidityPct()).isEqualTo(33.5);
    assertThat(event.getPressureHpa()).isEqualTo(1012.9);
    assertThat(event.getVocOhms()).isEqualTo(118000L);
    assertThat(event.getFirmwareVersion()).hasToString("sim-1.0");
    assertThat(event.getTs()).isCloseTo(Instant.now(), within(500, ChronoUnit.MILLIS));
  }

  @Test
  void leavesPressureAndGasNullWhenAbsent() throws MalformedTelemetryException {
    String json =
        "{\"deviceId\":\"printer-01\",\"seq\":42,\"tempC\":41.0,\"humidityPct\":22.0,"
            + "\"firmwareVersion\":\"0.1.0\"}";

    var event = parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8));

    assertThat(event.getPressureHpa()).isNull();
    assertThat(event.getVocOhms()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"tempC", "humidityPct", "pressureHpa", "vocOhms"})
  void throwsOnFailedSensorReadSentAsNull(String failedField) {
    String json =
        "{\"seq\":42,\"tempC\":41.0,\"humidityPct\":22.0,\"pressureHpa\":1013.0,"
            + "\"vocOhms\":120000,\"firmwareVersion\":\"0.1.0\"}";
    String failedRead =
        json.replaceFirst("\"" + failedField + "\":[0-9.]+", "\"" + failedField + "\":null");

    assertThatThrownBy(
            () -> parser.parse("printer-01", failedRead.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class)
        .rootCause()
        .hasMessageStartingWith(failedField);
  }

  @Test
  void deviceIdParameterOverridesPayloadDeviceId() throws MalformedTelemetryException {
    String json =
        "{\"deviceId\":\"someone-else\",\"seq\":1,\"tempC\":40.0,\"humidityPct\":30.0,"
            + "\"pressureHpa\":1013.0,\"vocOhms\":120000,\"firmwareVersion\":\"0.1.0\"}";

    var event = parser.parse("printer-02", json.getBytes(StandardCharsets.UTF_8));

    assertThat(event.getDeviceId()).hasToString("printer-02");
  }

  @Test
  void throwsOnMissingRequiredField() {
    String json = "{\"deviceId\":\"printer-01\",\"tempC\":40.0}";

    assertThatThrownBy(() -> parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class);
  }

  @Test
  void throwsOnWrongFieldType() {
    String json =
        "{\"deviceId\":\"printer-01\",\"seq\":1,\"tempC\":\"hot\",\"humidityPct\":30.0,"
            + "\"pressureHpa\":1013.0,\"vocOhms\":120000,\"firmwareVersion\":\"0.1.0\"}";

    assertThatThrownBy(() -> parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.7", "99999999999999999999"})
  void throwsOnCounterThatIsNotA64BitInteger(String seq) {
    String json =
        "{\"deviceId\":\"printer-01\",\"seq\":"
            + seq
            + ",\"tempC\":40.0,\"humidityPct\":30.0,"
            + "\"pressureHpa\":1013.0,\"vocOhms\":120000,\"firmwareVersion\":\"0.1.0\"}";

    assertThatThrownBy(() -> parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class)
        .hasRootCauseMessage("seq must be a 64-bit integer");
  }

  @Test
  void throwsOnInvalidJson() {
    assertThatThrownBy(
            () -> parser.parse("printer-01", "not json".getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class);
  }
}
