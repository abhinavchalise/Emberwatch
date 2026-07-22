package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.Test;

class TelemetryJsonParserTest {

  private final TelemetryJsonParser parser = new TelemetryJsonParser(new ObjectMapper());

  @Test
  void mapsFullPayloadWithParticulateFields() throws MalformedTelemetryException {
    String json =
        "{\"deviceId\":\"sim-01\",\"seq\":7,\"tempC\":41.2,\"humidityPct\":33.5,"
            + "\"pressureHpa\":1012.9,\"vocOhms\":118000,\"pm1\":3,\"pm2_5\":9,\"pm10\":12,"
            + "\"firmwareVersion\":\"sim-1.0\"}";

    var event = parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8));

    assertThat(event.getDeviceId()).hasToString("printer-01");
    assertThat(event.getSeq()).isEqualTo(7L);
    assertThat(event.getTempC()).isEqualTo(41.2);
    assertThat(event.getHumidityPct()).isEqualTo(33.5);
    assertThat(event.getPressureHpa()).isEqualTo(1012.9);
    assertThat(event.getVocOhms()).isEqualTo(118000L);
    assertThat(event.getPm1()).isEqualTo(3);
    assertThat(event.getPm25()).isEqualTo(9);
    assertThat(event.getPm10()).isEqualTo(12);
    assertThat(event.getFirmwareVersion()).hasToString("sim-1.0");
    assertThat(event.getTs()).isCloseTo(Instant.now(), within(500, ChronoUnit.MILLIS));
  }

  @Test
  void leavesParticulateFieldsNullWhenAbsent() throws MalformedTelemetryException {
    String json =
        "{\"deviceId\":\"printer-01\",\"seq\":3,\"tempC\":40.0,\"humidityPct\":30.0,"
            + "\"pressureHpa\":1013.0,\"vocOhms\":120000,\"firmwareVersion\":\"0.1.0\"}";

    var event = parser.parse("printer-01", json.getBytes(StandardCharsets.UTF_8));

    assertThat(event.getPm1()).isNull();
    assertThat(event.getPm25()).isNull();
    assertThat(event.getPm10()).isNull();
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

  @Test
  void throwsOnInvalidJson() {
    assertThatThrownBy(() -> parser.parse("printer-01", "not json".getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(MalformedTelemetryException.class);
  }
}
