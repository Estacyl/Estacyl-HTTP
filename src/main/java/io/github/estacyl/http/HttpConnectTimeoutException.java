package io.github.estacyl.http;

/**
 * Thrown when a connection, over which an {@link HttpRequest} or {@link WebSocket}
 * is intended to be sent, is not successfully established within a specified time period.
 * Modeled after {@code java.net.http.HttpConnectTimeoutException}.
 */
public class HttpConnectTimeoutException extends HttpTimeoutException {
    private static final long serialVersionUID = 1L;

    public HttpConnectTimeoutException(String message) {
        super(message);
    }

    public HttpConnectTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
