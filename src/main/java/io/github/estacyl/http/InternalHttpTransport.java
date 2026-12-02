package io.github.estacyl.http;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ProxySelector;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * Package-private transport SPI decoupling the pure-JDK public API from third-party HTTP libraries.
 */
abstract class InternalHttpTransport implements Closeable {
    static final class Config {
        final HttpClient.Version defaultVersion;
        final Duration connectTimeout;
        final Duration readTimeout;
        final long maxResponseBytes;
        final int maxConnections;
        final int maxConnectionsPerRoute;
        final int ioThreads;
        final SSLContext sslContext;
        final boolean customSslContext;
        final SSLParameters sslParameters;
        final ProxySelector proxySelector;
        final InetAddress localAddress;
        final Executor callbackExecutor;

        Config(HttpClient.Version defaultVersion,
               Duration connectTimeout,
               Duration readTimeout,
               long maxResponseBytes,
               int maxConnections,
               int maxConnectionsPerRoute,
               int ioThreads,
               SSLContext sslContext,
               boolean customSslContext,
               SSLParameters sslParameters,
               ProxySelector proxySelector,
               InetAddress localAddress,
               Executor callbackExecutor) {
            this.defaultVersion = defaultVersion;
            this.connectTimeout = connectTimeout;
            this.readTimeout = readTimeout;
            this.maxResponseBytes = maxResponseBytes;
            this.maxConnections = maxConnections;
            this.maxConnectionsPerRoute = maxConnectionsPerRoute;
            this.ioThreads = ioThreads;
            this.sslContext = sslContext;
            this.customSslContext = customSslContext;
            this.sslParameters = sslParameters;
            this.proxySelector = proxySelector;
            this.localAddress = localAddress;
            this.callbackExecutor = callbackExecutor;
        }
    }

    /**
     * Decision callback invoked once response status and headers have arrived, before body consumption.
     * Returning {@code null} instructs the transport to abort/discard the response body and complete with a
     * header-only response (used for retries and redirects).
     */
    interface ResponseDecision<T> {
        HttpResponse.BodySubscriber<T> decide(HttpResponse.ResponseInfo info) throws IOException;
    }

    /**
     * Executes a single HTTP exchange (without retries or redirects, which are orchestrated by {@link HttpClient}).
     */
    abstract <T> CompletableFuture<HttpResponse<T>> executeSingle(
            HttpRequest request,
            HttpClient.Version effectiveVersion,
            Map<String, List<String>> effectiveHeaders,
            Duration deadline,
            ResponseDecision<T> decision);

    abstract void initiateShutdown();

    abstract void shutdownNow();

    abstract boolean isTerminated();

    abstract boolean awaitTermination(Duration timeout) throws InterruptedException;

    @Override
    public abstract void close() throws IOException;
}
