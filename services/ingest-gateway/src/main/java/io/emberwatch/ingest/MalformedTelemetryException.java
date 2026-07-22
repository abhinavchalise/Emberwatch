package io.emberwatch.ingest;

public class MalformedTelemetryException extends Exception {

  public MalformedTelemetryException(String message, Throwable cause) {
    super(message, cause);
  }
}
