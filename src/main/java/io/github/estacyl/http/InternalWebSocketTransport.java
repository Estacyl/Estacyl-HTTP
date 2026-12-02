package io.github.estacyl.http;

import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * Package-private WebSocket transport SPI decoupling the pure-JDK public API from third-party WebSocket libraries.
 */
interface InternalWebSocketTransport {
    CompletableFuture<WebSocket> connect(
            URI uri,
            Map<String, List<String>> headers,
            List<String> subprotocols,
            Duration connectTimeout,
            SSLContext sslContext,
            SSLParameters sslParameters,
            ProxySelector proxySelector,
            CookieHandler cookieHandler,
            Executor callbackExecutor,
            WebSocket.Listener listener,
            Runnable onClosed);
}
