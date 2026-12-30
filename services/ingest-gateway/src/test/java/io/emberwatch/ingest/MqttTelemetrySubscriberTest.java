package io.emberwatch.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import org.apache.kafka.common.errors.SerializationException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class MqttTelemetrySubscriberTest {

  @Test
  void logsReadingLostToAThrowingSendInsteadOfRethrowing(CapturedOutput output) {
    MqttToKafkaBridge bridge = mock();
    doThrow(new SerializationException("registry unreachable"))
        .when(bridge)
        .onMessage(anyString(), any());
    var subscriber = new MqttTelemetrySubscriber(new MqttProperties("tcp://unused:1883"), bridge);

    assertThatCode(() ->
            subscriber.messageArrived(
                "emberwatch/telemetry/printer-01", new MqttMessage(new byte[0])))
        .doesNotThrowAnyException();

    assertThat(output)
        .contains("ERROR")
        .contains("Dropped a reading from emberwatch/telemetry/printer-01")
        .contains("registry unreachable");
  }
}
