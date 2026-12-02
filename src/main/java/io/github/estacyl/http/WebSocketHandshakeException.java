package io.github.estacyl.http;

import java.io.IOException;

/**
 * Thrown when the WebSocket opening handshake fails.
 * Modeled after {@code java.net.http.WebSocketHandshakeException}.
 */
public final class WebSocketHandshakeException extends IOException {
    private static final long serialVersionUID = 1L;
    private final transient HttpResponse<?> response;

    public WebSocketHandshakeException(HttpResponse<?> response) {
        super(response == null ? "WebSocket handshake failed"
                : "WebSocket handshake failed with status " + response.statusCode());
        this.response = response;
    }

    public WebSocketHandshakeException(HttpResponse<?> response, Throwable cause) {
        super(response == null ? "WebSocket handshake failed"
                : "WebSocket handshake failed with status " + response.statusCode(), cause);
        this.response = response;
    }

    /**
     * Returns the HTTP response received from the server during the failed handshake, if available.
     *
     * @return the HTTP response, or {@code null} if unavailable
     */
    public HttpResponse<?> getResponse() {
        return response;
    }

    @Override
    public WebSocketHandshakeException initCause(Throwable cause) {
        return (WebSocketHandshakeException) super.initCause(cause);
    }
}
