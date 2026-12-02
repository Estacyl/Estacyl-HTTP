package io.github.estacyl.http;

import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * A WebSocket client modeled after Java 21 {@code java.net.http.WebSocket}.
 *
 * <p>Instances are created via {@link HttpClient#newWebSocketBuilder()}.
 * Receive-side demand is explicitly controlled through {@link #request(long)}.
 */
public interface WebSocket {
    /**
     * The WebSocket Close message status code ({@value}), indicating normal closure.
     */
    int NORMAL_CLOSURE = 1000;

    /**
     * Sends textual data with characters from the given character sequence.
     *
     * @param data the data
     * @param last {@code true} if this invocation completes the message, {@code false} otherwise
     * @return a {@code CompletableFuture} that completes with this {@code WebSocket} when sent
     */
    CompletableFuture<WebSocket> sendText(CharSequence data, boolean last);

    /**
     * Sends binary data with bytes from the given buffer.
     *
     * @param data the data
     * @param last {@code true} if this invocation completes the message, {@code false} otherwise
     * @return a {@code CompletableFuture} that completes with this {@code WebSocket} when sent
     */
    CompletableFuture<WebSocket> sendBinary(ByteBuffer data, boolean last);

    /**
     * Sends a Ping message with bytes from the given buffer (at most 125 bytes).
     *
     * @param message the message
     * @return a {@code CompletableFuture} that completes with this {@code WebSocket} when sent
     */
    CompletableFuture<WebSocket> sendPing(ByteBuffer message);

    /**
     * Sends a Pong message with bytes from the given buffer (at most 125 bytes).
     *
     * @param message the message
     * @return a {@code CompletableFuture} that completes with this {@code WebSocket} when sent
     */
    CompletableFuture<WebSocket> sendPong(ByteBuffer message);

    /**
     * Initiates an orderly closure of this {@code WebSocket}'s output by sending a Close message.
     *
     * @param statusCode the status code (RFC 6455)
     * @param reason     the reason (at most 123 UTF-8 bytes)
     * @return a {@code CompletableFuture} that completes with this {@code WebSocket} when sent
     */
    CompletableFuture<WebSocket> sendClose(int statusCode, String reason);

    /**
     * Increments the counter of invocations of receive methods.
     *
     * @param n a positive integer
     * @throws IllegalArgumentException if {@code n <= 0}
     */
    void request(long n);

    /**
     * Returns the negotiated subprotocol used by this {@code WebSocket}, or an empty string if none.
     *
     * @return the negotiated subprotocol, never {@code null}
     */
    String getSubprotocol();

    /**
     * Tells whether this {@code WebSocket} is permanently closed for sending messages.
     *
     * @return {@code true} if closed for sending, {@code false} otherwise
     */
    boolean isOutputClosed();

    /**
     * Tells whether this {@code WebSocket} is permanently closed for receiving messages.
     *
     * @return {@code true} if closed for receiving, {@code false} otherwise
     */
    boolean isInputClosed();

    /**
     * Closes this {@code WebSocket}'s input and output abruptly.
     */
    void abort();

    /**
     * A builder of {@link WebSocket} clients.
     */
    interface Builder {
        /**
         * Adds the given name-value pair to the list of additional HTTP headers sent during the opening handshake.
         *
         * @param name  the header name
         * @param value the header value
         * @return this builder
         */
        Builder header(String name, String value);

        /**
         * Sets a timeout for establishing a {@code WebSocket} connection.
         *
         * @param timeout the non-negative positive duration
         * @return this builder
         */
        Builder connectTimeout(Duration timeout);

        /**
         * Sets a request for the given subprotocols in preference order.
         *
         * @param mostPreferred   the most preferred subprotocol
         * @param lesserPreferred lesser preferred subprotocols
         * @return this builder
         */
        Builder subprotocols(String mostPreferred, String... lesserPreferred);

        /**
         * Builds a {@link WebSocket} connected to the given URI.
         *
         * @param uri      the {@code ws} or {@code wss} URI
         * @param listener the receiving listener
         * @return a {@code CompletableFuture} that completes with the connected {@code WebSocket}
         */
        CompletableFuture<WebSocket> buildAsync(URI uri, Listener listener);
    }

    /**
     * The receiving interface of {@link WebSocket}.
     *
     * <p>Listener methods are invoked sequentially without overlap. Receiving additional messages
     * requires incrementing demand via {@link WebSocket#request(long)}.
     */
    interface Listener {
        /**
         * A {@code WebSocket} has been connected. Always invoked before any other listener method.
         *
         * @param webSocket the connected {@code WebSocket}
         */
        default void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        /**
         * A textual data fragment has been received.
         *
         * @param webSocket the {@code WebSocket}
         * @param data      the text fragment
         * @param last      {@code true} if this completes the message
         * @return a {@code CompletionStage} that completes when processing finishes, or {@code null}
         */
        default CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            webSocket.request(1);
            return null;
        }

        /**
         * A binary data fragment has been received.
         *
         * @param webSocket the {@code WebSocket}
         * @param data      the binary fragment
         * @param last      {@code true} if this completes the message
         * @return a {@code CompletionStage} that completes when processing finishes, or {@code null}
         */
        default CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
            webSocket.request(1);
            return null;
        }

        /**
         * A Ping message has been received.
         *
         * @param webSocket the {@code WebSocket}
         * @param message   the ping payload
         * @return a {@code CompletionStage} that completes when processing finishes, or {@code null}
         */
        default CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        /**
         * A Pong message has been received.
         *
         * @param webSocket the {@code WebSocket}
         * @param message   the pong payload
         * @return a {@code CompletionStage} that completes when processing finishes, or {@code null}
         */
        default CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        /**
         * A Close message has been received.
         *
         * @param webSocket  the {@code WebSocket}
         * @param statusCode the status code
         * @param reason     the reason string
         * @return a {@code CompletionStage} that completes when the client may send its closing response, or {@code null}
         */
        default CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            return null;
        }

        /**
         * An error has occurred.
         *
         * @param webSocket the {@code WebSocket}
         * @param error     the error
         */
        default void onError(WebSocket webSocket, Throwable error) {
        }
    }
}
