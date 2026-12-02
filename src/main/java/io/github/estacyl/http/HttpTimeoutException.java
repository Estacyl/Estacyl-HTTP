package io.github.estacyl.http;

import java.io.IOException;

/**
 * Thrown when a response is not received within a specified time period.
 * Modeled after {@code java.net.http.HttpTimeoutException}.
 */
public class HttpTimeoutException extends IOException {
    private static final long serialVersionUID = 1L;

    public HttpTimeoutException(String message) {
        super(message);
    }

    public HttpTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
