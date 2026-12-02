package io.github.estacyl.http;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLSession;
import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManager;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner;
import org.apache.hc.client5.http.impl.routing.SystemDefaultRoutePlanner;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.routing.HttpRoutePlanner;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.EntityDetails;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.ProtocolVersion;
import org.apache.hc.core5.http.message.BasicHttpRequest;
import org.apache.hc.core5.http.nio.AsyncEntityProducer;
import org.apache.hc.core5.http.nio.AsyncRequestProducer;
import org.apache.hc.core5.http.nio.AsyncResponseConsumer;
import org.apache.hc.core5.http.nio.CapacityChannel;
import org.apache.hc.core5.http.nio.DataStreamChannel;
import org.apache.hc.core5.http.nio.support.BasicRequestProducer;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.http2.config.H2Config;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.reactor.IOReactorStatus;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

/**
 * Apache HttpClient 5 asynchronous NIO transport providing genuine HTTP/1.1 & HTTP/2 (ALPN, multiplexing),
 * bounded connection pooling, non-blocking uploads/downloads, and true CapacityChannel backpressure.
 */
final class InternalApacheTransport extends InternalHttpTransport {
    private static final int STREAM_CHUNK_BYTES = 16 * 1024;
    private static final int CONSUMER_WINDOW_BYTES = 64 * 1024;
    private static final int STREAM_UPLOAD_QUEUE_SLOTS = 4;

    private final Config config;
    private final InternalAlpnTlsStrategy tlsStrategy;
    private final CloseableHttpAsyncClient primaryClient;
    private final HttpClient.Version primaryVersion;
    private volatile CloseableHttpAsyncClient alternateClient;
    private final Object alternateLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService streamPumpExecutor;

    InternalApacheTransport(Config config) {
        this.config = config;
        this.tlsStrategy = new InternalAlpnTlsStrategy(
                config.sslContext, config.customSslContext, config.sslParameters);
        this.primaryVersion = config.defaultVersion;
        this.primaryClient = createAsyncClient(config.defaultVersion);
        this.primaryClient.start();
        this.streamPumpExecutor = Executors.newCachedThreadPool(daemonFactory("estacyl-http-upload"));
    }

    private CloseableHttpAsyncClient createAsyncClient(HttpClient.Version version) {
        HttpVersionPolicy policy = version == HttpClient.Version.HTTP_2
                ? HttpVersionPolicy.NEGOTIATE
                : HttpVersionPolicy.FORCE_HTTP_1;

        Timeout connectTimeout = toTimeout(config.connectTimeout);
        Timeout readTimeout = toTimeout(config.readTimeout);

        PoolingAsyncClientConnectionManager connManager = PoolingAsyncClientConnectionManagerBuilder.create()
                .setTlsStrategy(tlsStrategy)
                .setMaxConnTotal(config.maxConnections)
                .setMaxConnPerRoute(config.maxConnectionsPerRoute)
                .setMessageMultiplexing(version == HttpClient.Version.HTTP_2)
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(connectTimeout)
                        .setSocketTimeout(readTimeout)
                        .build())
                .setDefaultTlsConfig(TlsConfig.custom()
                        .setHandshakeTimeout(connectTimeout)
                        .setVersionPolicy(policy)
                        .build())
                .build();

        IOReactorConfig ioConfig = IOReactorConfig.custom()
                .setIoThreadCount(config.ioThreads)
                .setSoTimeout(readTimeout)
                .setTcpNoDelay(true)
                .build();

        RequestConfig defaultRequestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(connectTimeout)
                .setResponseTimeout(readTimeout)
                .setRedirectsEnabled(false)
                .setAuthenticationEnabled(false)
                .build();

        HttpAsyncClientBuilder builder = HttpAsyncClients.custom()
                .setConnectionManager(connManager)
                .setIOReactorConfig(ioConfig)
                .setH2Config(H2Config.custom()
                        .setPushEnabled(false)
                        .setInitialWindowSize(CONSUMER_WINDOW_BYTES)
                        .build())
                .setDefaultRequestConfig(defaultRequestConfig)
                .setThreadFactory(daemonFactory("estacyl-http-io-" + version.name().toLowerCase(Locale.ROOT)))
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .disableCookieManagement()
                .disableAuthCaching()
                .evictExpiredConnections();

        HttpRoutePlanner routePlanner = buildRoutePlanner();
        if (routePlanner != null) {
            builder.setRoutePlanner(routePlanner);
        }

        return builder.build();
    }

    private HttpRoutePlanner buildRoutePlanner() {
        final InetAddress localAddr = config.localAddress;
        if (config.proxySelector != null) {
            if (localAddr == null) {
                return new SystemDefaultRoutePlanner(config.proxySelector);
            }
            return new SystemDefaultRoutePlanner(config.proxySelector) {
                @Override
                protected InetAddress determineLocalAddress(HttpHost firstHop, HttpContext context) {
                    return localAddr;
                }
            };
        }
        if (localAddr != null) {
            return new DefaultRoutePlanner(null) {
                @Override
                protected InetAddress determineLocalAddress(HttpHost firstHop, HttpContext context) {
                    return localAddr;
                }
            };
        }
        return null;
    }

    private CloseableHttpAsyncClient clientFor(HttpClient.Version version) throws IOException {
        if (closed.get()) {
            throw new IOException("HTTP client is closed");
        }
        if (version == primaryVersion) {
            return primaryClient;
        }
        CloseableHttpAsyncClient alt = alternateClient;
        if (alt != null) {
            return alt;
        }
        synchronized (alternateLock) {
            if (closed.get()) {
                throw new IOException("HTTP client is closed");
            }
            if (alternateClient == null) {
                CloseableHttpAsyncClient created = createAsyncClient(version);
                created.start();
                alternateClient = created;
            }
            return alternateClient;
        }
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> executeSingle(
            HttpRequest request,
            HttpClient.Version effectiveVersion,
            Map<String, List<String>> effectiveHeaders,
            Duration deadline,
            ResponseDecision<T> decision) {

        final SingleExchangeFuture<T> future = new SingleExchangeFuture<>();
        final CloseableHttpAsyncClient client;
        try {
            client = clientFor(effectiveVersion);
        } catch (IOException e) {
            future.completeExceptionally(e);
            return future;
        }

        BasicHttpRequest nativeRequest = new BasicHttpRequest(request.method(), request.uri());
        for (Map.Entry<String, List<String>> e : effectiveHeaders.entrySet()) {
            for (String v : e.getValue()) {
                nativeRequest.addHeader(e.getKey(), v);
            }
        }

        AsyncEntityProducer entityProducer = null;
        if (request.bodyPublisher() != null) {
            try {
                entityProducer = createEntityProducer(request.bodyPublisher(), effectiveHeaders);
            } catch (Throwable t) {
                future.completeExceptionally(t instanceof IOException ? t : new IOException(t));
                return future;
            }
        }

        HttpClientContext context = HttpClientContext.create();
        Timeout responseTimeout = toTimeout(deadline);
        RequestConfig reqConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(toTimeout(config.connectTimeout))
                .setResponseTimeout(responseTimeout)
                .setExpectContinueEnabled(request.expectContinue())
                .setRedirectsEnabled(false)
                .setAuthenticationEnabled(false)
                .build();
        context.setRequestConfig(reqConfig);

        AsyncRequestProducer requestProducer = new BasicRequestProducer(nativeRequest, entityProducer);
        StreamingResponseConsumer<T> consumer = new StreamingResponseConsumer<>(
                request,
                context,
                config.maxResponseBytes,
                config.callbackExecutor,
                decision,
                future);

        Future<HttpResponse<T>> apacheFuture = client.execute(
                requestProducer,
                consumer,
                context,
                new FutureCallback<HttpResponse<T>>() {
                    @Override
                    public void completed(HttpResponse<T> result) {
                        if (result != null && !consumer.wasDeliveredToFuture()) {
                            if (!future.complete(result)) {
                                closeBodyQuietly(result);
                            }
                        }
                    }

                    @Override
                    public void failed(Exception ex) {
                        Throwable mapped = mapException(ex);
                        consumer.failFromTransport(mapped);
                    }

                    @Override
                    public void cancelled() {
                        IOException cancelEx = new InterruptedIOException("Request cancelled");
                        consumer.failFromTransport(cancelEx);
                    }
                });

        future.attach(apacheFuture, consumer);
        return future;
    }

    private AsyncEntityProducer createEntityProducer(
            HttpRequest.BodyPublisher publisher,
            Map<String, List<String>> headers) throws IOException {
        String contentType = firstHeader(headers, "Content-Type");
        long length = publisher.contentLength();
        if (length < -1) {
            throw new IOException("Invalid body length: " + length);
        }
        if (publisher == HttpRequest.BodyPublishers.EMPTY || length == 0) {
            return new ByteArrayEntityProducer(new byte[0], 0, 0, contentType);
        }
        if (publisher instanceof HttpRequest.ByteArrayBodyPublisher) {
            HttpRequest.ByteArrayBodyPublisher bp = (HttpRequest.ByteArrayBodyPublisher) publisher;
            return new ByteArrayEntityProducer(bp.bytes(), bp.offset(), bp.length(), contentType);
        }
        if (publisher instanceof HttpRequest.FileBodyPublisher) {
            HttpRequest.FileBodyPublisher fp = (HttpRequest.FileBodyPublisher) publisher;
            return new FileEntityProducer(fp.filePath(), length, contentType);
        }
        if (publisher instanceof HttpRequest.ReactiveBodyPublisher) {
            HttpRequest.ReactiveBodyPublisher rp = (HttpRequest.ReactiveBodyPublisher) publisher;
            return new FlowPublisherEntityProducer(rp.delegate(), length, contentType);
        }
        return new InputStreamEntityProducer(publisher, length, contentType, streamPumpExecutor);
    }

    private static String firstHeader(Map<String, List<String>> headers, String name) {
        List<String> values = headers.get(name);
        return (values == null || values.isEmpty()) ? null : values.get(0);
    }

    private static Throwable mapException(Throwable ex) {
        if (ex == null) {
            return new IOException("Unknown transport error");
        }
        if (ex instanceof HttpTimeoutException) {
            return ex;
        }
        if (ex instanceof ConnectTimeoutException || ex instanceof ConnectionRequestTimeoutException) {
            return new HttpConnectTimeoutException(ex.getMessage(), ex);
        }
        if (ex instanceof SocketTimeoutException) {
            String msg = ex.getMessage();
            if (msg != null && msg.toLowerCase(Locale.ROOT).contains("connect")) {
                return new HttpConnectTimeoutException(msg, ex);
            }
            return new HttpTimeoutException(msg != null ? msg : "Request timed out", ex);
        }
        if (ex instanceof IOException) {
            return ex;
        }
        return new IOException(ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName(), ex);
    }

    @Override
    public void initiateShutdown() {
        closed.set(true);
        primaryClient.close(CloseMode.GRACEFUL);
        CloseableHttpAsyncClient alt = alternateClient;
        if (alt != null) {
            alt.close(CloseMode.GRACEFUL);
        }
        streamPumpExecutor.shutdown();
    }

    @Override
    public void shutdownNow() {
        closed.set(true);
        primaryClient.close(CloseMode.IMMEDIATE);
        CloseableHttpAsyncClient alt = alternateClient;
        if (alt != null) {
            alt.close(CloseMode.IMMEDIATE);
        }
        streamPumpExecutor.shutdownNow();
    }

    @Override
    public boolean isTerminated() {
        boolean primaryDone = primaryClient.getStatus() == IOReactorStatus.SHUT_DOWN;
        CloseableHttpAsyncClient alt = alternateClient;
        boolean altDone = alt == null || alt.getStatus() == IOReactorStatus.SHUT_DOWN;
        return primaryDone && altDone && streamPumpExecutor.isTerminated();
    }

    @Override
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        long remMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
        primaryClient.awaitShutdown(TimeValue.ofMilliseconds(remMs));
        CloseableHttpAsyncClient alt = alternateClient;
        if (alt != null) {
            remMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            alt.awaitShutdown(TimeValue.ofMilliseconds(remMs));
        }
        long remNs = Math.max(0L, deadline - System.nanoTime());
        return streamPumpExecutor.awaitTermination(remNs, TimeUnit.NANOSECONDS) && isTerminated();
    }

    @Override
    public void close() throws IOException {
        shutdownNow();
    }

    private static Timeout toTimeout(Duration d) {
        return Timeout.ofMilliseconds(Math.max(1L, d.toMillis()));
    }

    private static ThreadFactory daemonFactory(final String prefix) {
        final AtomicInteger id = new AtomicInteger(1);
        return r -> {
            Thread t = new Thread(r, prefix + "-" + id.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
    }

    private static void closeBodyQuietly(HttpResponse<?> response) {
        if (response != null && response.body() instanceof AutoCloseable) {
            try {
                ((AutoCloseable) response.body()).close();
            } catch (Exception ignored) {
            }
        }
    }

    /** Cancellable single-attempt future linking caller cancellation to Apache HC5 stream cancellation. */
    private static final class SingleExchangeFuture<T> extends CompletableFuture<HttpResponse<T>> {
        private Future<HttpResponse<T>> apacheFuture;
        private StreamingResponseConsumer<T> consumer;

        synchronized void attach(Future<HttpResponse<T>> f, StreamingResponseConsumer<T> c) {
            this.apacheFuture = f;
            this.consumer = c;
            if (isCancelled() || isCompletedExceptionally()) {
                c.cancelFromUpstream();
                f.cancel(true);
            }
        }

        void cancelTransport() {
            Future<HttpResponse<T>> f;
            synchronized (this) {
                f = this.apacheFuture;
            }
            if (f != null) {
                f.cancel(true);
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) {
                Future<HttpResponse<T>> f;
                StreamingResponseConsumer<T> c;
                synchronized (this) {
                    f = this.apacheFuture;
                    c = this.consumer;
                }
                if (c != null) {
                    c.cancelFromUpstream();
                }
                if (f != null) {
                    f.cancel(true);
                }
            }
            return cancelled;
        }
    }

    /**
     * Non-blocking response consumer bridging Apache HC5's {@link CapacityChannel} directly to
     * {@link HttpResponse.BodySubscriber} demand, with strict byte limits and serialized off-reactor delivery.
     */
    private static final class StreamingResponseConsumer<T> implements AsyncResponseConsumer<HttpResponse<T>> {
        private final HttpRequest request;
        private final HttpClientContext context;
        private final long maxResponseBytes;
        private final Executor callbackExecutor;
        private final ResponseDecision<T> decision;
        private final SingleExchangeFuture<T> exchangeFuture;

        private final Object lock = new Object();
        private final Deque<ByteBuffer> queue = new ArrayDeque<>();
        private int bufferedBytes;
        private long bytesReceived;
        private long demand;
        private CapacityChannel capacityChannel;
        private boolean capacityPending;
        private boolean subscribed;
        private boolean streamEnded;
        private boolean cancelled;
        private boolean failed;
        private Throwable terminalError;
        private boolean drainScheduled;
        private boolean discardBody;

        private volatile HttpResponse.BodySubscriber<T> subscriber;
        private volatile int statusCode;
        private volatile HttpHeaders responseHeaders = HttpHeaders.EMPTY;
        private volatile HttpClient.Version negotiatedVersion = HttpClient.Version.HTTP_1_1;
        private volatile SSLSession sslSession;
        private volatile FutureCallback<HttpResponse<T>> apacheCallback;
        private volatile HttpResponse<T> completedResponse;
        private final AtomicBoolean terminalDelivered = new AtomicBoolean();
        private final AtomicBoolean responseCompleted = new AtomicBoolean();
        private final AtomicBoolean apacheCompleted = new AtomicBoolean();

        boolean wasDeliveredToFuture() {
            return responseCompleted.get();
        }

        StreamingResponseConsumer(HttpRequest request,
                                  HttpClientContext context,
                                  long maxResponseBytes,
                                  Executor callbackExecutor,
                                  ResponseDecision<T> decision,
                                  SingleExchangeFuture<T> exchangeFuture) {
            this.request = request;
            this.context = context;
            this.maxResponseBytes = maxResponseBytes;
            this.callbackExecutor = callbackExecutor;
            this.decision = decision;
            this.exchangeFuture = exchangeFuture;
        }

        @Override
        public void consumeResponse(org.apache.hc.core5.http.HttpResponse response,
                                    EntityDetails entityDetails,
                                    HttpContext httpContext,
                                    FutureCallback<HttpResponse<T>> resultCallback) throws HttpException, IOException {
            this.apacheCallback = resultCallback;
            this.statusCode = response.getCode();
            Map<String, List<String>> headerMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            for (Header h : response.getHeaders()) {
                headerMap.computeIfAbsent(h.getName(), k -> new ArrayList<>()).add(h.getValue());
            }
            this.responseHeaders = HttpHeaders.copy(headerMap);
            this.negotiatedVersion = extractVersion(response, httpContext);
            this.sslSession = context.getSSLSession();

            HttpResponse.ResponseInfo info = HttpResponse.responseInfo(statusCode, responseHeaders, negotiatedVersion);
            HttpResponse.BodySubscriber<T> sub;
            try {
                sub = decision.decide(info);
            } catch (Throwable t) {
                IOException ioe = unwrapDecisionError(t);
                resultCallback.failed(ioe);
                exchangeFuture.completeExceptionally(ioe);
                exchangeFuture.cancelTransport();
                return;
            }

            if (sub == null) {
                // Retry / redirect / auth: do not consume response body; abort stream cleanly and return headers.
                synchronized (lock) {
                    discardBody = true;
                }
                HttpResponse<T> headerOnly = new HttpResponse<>(
                        statusCode, request, request.uri(), responseHeaders, null, negotiatedVersion, sslSession, null);
                completedResponse = headerOnly;
                if (responseCompleted.compareAndSet(false, true)) {
                    exchangeFuture.complete(headerOnly);
                }
                completeApacheOnce(headerOnly);
                if (entityDetails != null) {
                    // Abort remaining unread body on retry/redirect so large error bodies aren't downloaded.
                    exchangeFuture.cancelTransport();
                }
                return;
            }

            if (entityDetails != null && entityDetails.getContentLength() > maxResponseBytes) {
                IOException limitEx = new IOException("Response exceeds configured limit");
                failApacheOnce(limitEx);
                exchangeFuture.completeExceptionally(limitEx);
                exchangeFuture.cancelTransport();
                return;
            }

            this.subscriber = sub;
            final boolean hasEntity = entityDetails != null;

            // Attach body completion stage: completes immediately for streaming bodies (ofInputStream/ofLines/ofPublisher)
            // or after EOF for buffered/file bodies. Do NOT complete apacheCallback until streamEnd so streaming bodies
            // keep the underlying connection open until consumed or closed.
            sub.getBody().whenComplete((bodyValue, bodyErr) -> {
                if (bodyErr != null) {
                    Throwable cause = unwrap(bodyErr);
                    if (responseCompleted.compareAndSet(false, true)) {
                        exchangeFuture.completeExceptionally(cause);
                    }
                    failApacheOnce(cause instanceof Exception ? (Exception) cause : new IOException(cause));
                    cancelFromSubscriber();
                } else {
                    HttpResponse<T> httpResponse = new HttpResponse<>(
                            statusCode, request, request.uri(), responseHeaders, bodyValue,
                            negotiatedVersion, sslSession, null);
                    completedResponse = httpResponse;
                    if (responseCompleted.compareAndSet(false, true)) {
                        if (!exchangeFuture.complete(httpResponse)) {
                            closeBodyQuietly(httpResponse);
                            cancelFromSubscriber();
                        }
                    }
                    boolean ended;
                    synchronized (lock) {
                        ended = streamEnded;
                    }
                    if (ended) {
                        completeApacheOnce(httpResponse);
                    }
                }
            });

            if (!hasEntity) {
                synchronized (lock) {
                    streamEnded = true;
                }
            }

            // Deliver onSubscribe off the I/O reactor thread so blocking subscribers cannot starve NIO.
            // Per Reactive Streams Rule 1.9, onSubscribe must still precede onError even if the
            // transport already detected a body error (such as response size limit on an early chunk).
            dispatchSafe(() -> {
                synchronized (lock) {
                    if (cancelled) {
                        Throwable err = terminalError != null
                                ? terminalError : new InterruptedIOException("Request cancelled");
                        if (responseCompleted.compareAndSet(false, true)) {
                            exchangeFuture.completeExceptionally(err);
                        }
                        return;
                    }
                }
                try {
                    sub.onSubscribe(new BackpressureSubscription());
                } catch (Throwable t) {
                    failLocally(t);
                    return;
                }
                synchronized (lock) {
                    subscribed = true;
                    maybeGrantCapacityLocked();
                }
                scheduleDrain();
            });
        }

        @Override
        public void informationResponse(org.apache.hc.core5.http.HttpResponse response, HttpContext context) {
            // 1xx informational responses ignored
        }

        @Override
        public void updateCapacity(CapacityChannel channel) throws IOException {
            synchronized (lock) {
                if (discardBody || cancelled || failed) {
                    return;
                }
                this.capacityChannel = channel;
                this.capacityPending = true;
                maybeGrantCapacityLocked();
            }
        }

        @Override
        public void consume(ByteBuffer src) throws IOException {
            int len = src.remaining();
            if (len == 0) {
                return;
            }
            boolean overLimit = false;
            synchronized (lock) {
                if (discardBody || cancelled || failed) {
                    src.position(src.limit());
                    return;
                }
                bytesReceived += len;
                if (bytesReceived > maxResponseBytes) {
                    overLimit = true;
                    failed = true;
                    terminalError = new IOException("Response exceeds configured limit");
                    queue.clear();
                    bufferedBytes = 0;
                } else {
                    byte[] copy = new byte[len];
                    src.get(copy);
                    queue.addLast(ByteBuffer.wrap(copy));
                    bufferedBytes += len;
                }
            }
            if (overLimit) {
                IOException limitEx = new IOException("Response exceeds configured limit");
                scheduleDrain();
                throw limitEx;
            }
            scheduleDrain();
        }

        @Override
        public void streamEnd(List<? extends Header> trailers) {
            synchronized (lock) {
                if (discardBody) {
                    return;
                }
                streamEnded = true;
            }
            HttpResponse<T> done = completedResponse;
            if (done != null) {
                completeApacheOnce(done);
            }
            scheduleDrain();
        }

        private void completeApacheOnce(HttpResponse<T> resp) {
            if (apacheCompleted.compareAndSet(false, true) && apacheCallback != null) {
                apacheCallback.completed(resp);
            }
        }

        private void failApacheOnce(Exception ex) {
            if (apacheCompleted.compareAndSet(false, true) && apacheCallback != null) {
                apacheCallback.failed(ex);
            }
        }

        @Override
        public void failed(Exception cause) {
            failFromTransport(mapException(cause));
        }

        void failFromTransport(Throwable error) {
            boolean hasSub;
            synchronized (lock) {
                if (discardBody) {
                    return;
                }
                if (!failed) {
                    failed = true;
                    terminalError = error;
                }
                hasSub = subscriber != null;
            }
            if (!hasSub) {
                if (responseCompleted.compareAndSet(false, true)) {
                    exchangeFuture.completeExceptionally(error);
                }
                return;
            }
            scheduleDrain();
        }

        void cancelFromUpstream() {
            synchronized (lock) {
                if (cancelled) {
                    return;
                }
                cancelled = true;
                if (terminalError == null) {
                    terminalError = new InterruptedIOException("Request cancelled");
                }
                queue.clear();
                bufferedBytes = 0;
            }
            scheduleDrain();
        }

        private void cancelFromSubscriber() {
            boolean first;
            synchronized (lock) {
                first = !cancelled;
                cancelled = true;
                queue.clear();
                bufferedBytes = 0;
            }
            if (first) {
                exchangeFuture.cancelTransport();
            }
        }

        private void failLocally(Throwable error) {
            synchronized (lock) {
                if (!failed) {
                    failed = true;
                    terminalError = error;
                }
                queue.clear();
                bufferedBytes = 0;
            }
            exchangeFuture.cancelTransport();
            scheduleDrain();
        }

        private void maybeGrantCapacityLocked() {
            if (capacityChannel == null || !capacityPending || cancelled || failed || discardBody || streamEnded) {
                return;
            }
            if (demand <= 0 || bufferedBytes >= CONSUMER_WINDOW_BYTES) {
                return;
            }
            int toGrant = Math.max(STREAM_CHUNK_BYTES, CONSUMER_WINDOW_BYTES - bufferedBytes);
            capacityPending = false;
            try {
                capacityChannel.update(toGrant);
            } catch (IOException ignored) {
            }
        }

        private void scheduleDrain() {
            synchronized (lock) {
                if (drainScheduled || subscriber == null || !subscribed) {
                    return;
                }
                drainScheduled = true;
            }
            dispatchSafe(this::drainLoop);
        }

        private void drainLoop() {
            final HttpResponse.BodySubscriber<T> sub = this.subscriber;
            while (true) {
                ByteBuffer nextChunk = null;
                boolean deliverComplete = false;
                Throwable deliverError = null;

                synchronized (lock) {
                    if (cancelled && terminalError == null) {
                        drainScheduled = false;
                        return;
                    }
                    if (failed || (cancelled && terminalError != null)) {
                        deliverError = terminalError;
                        drainScheduled = false;
                    } else if (demand > 0 && !queue.isEmpty()) {
                        nextChunk = queue.pollFirst();
                        bufferedBytes -= nextChunk.remaining();
                        if (demand != Long.MAX_VALUE) {
                            demand--;
                        }
                        maybeGrantCapacityLocked();
                    } else if (streamEnded && queue.isEmpty()) {
                        deliverComplete = true;
                        drainScheduled = false;
                    } else {
                        maybeGrantCapacityLocked();
                        drainScheduled = false;
                        return;
                    }
                }

                if (deliverError != null) {
                    if (terminalDelivered.compareAndSet(false, true)) {
                        try {
                            sub.onError(deliverError);
                        } catch (Throwable ignored) {
                        }
                    }
                    return;
                }

                if (nextChunk != null) {
                    try {
                        sub.onNext(Collections.singletonList(nextChunk.asReadOnlyBuffer()));
                    } catch (Throwable t) {
                        failLocally(t);
                        synchronized (lock) {
                            drainScheduled = false;
                        }
                        scheduleDrain();
                        return;
                    }
                    continue;
                }

                if (deliverComplete) {
                    if (terminalDelivered.compareAndSet(false, true)) {
                        try {
                            sub.onComplete();
                        } catch (Throwable t) {
                            sub.onError(t);
                        }
                    }
                    return;
                }
            }
        }

        private void dispatchSafe(Runnable task) {
            try {
                callbackExecutor.execute(task);
            } catch (RejectedExecutionException rejected) {
                // Client executor shutting down: run inline or fail cleanly without dropping signals.
                task.run();
            }
        }

        @Override
        public void releaseResources() {
            synchronized (lock) {
                // Only release the I/O reactor's capacity channel; do NOT discard already-copied chunks
                // still awaiting delivery to the off-reactor BodySubscriber.
                capacityChannel = null;
            }
        }

        private final class BackpressureSubscription implements Flow.Subscription {
            @Override
            public void request(long n) {
                if (n <= 0) {
                    failLocally(new IllegalArgumentException("Non-positive subscription request: " + n));
                    return;
                }
                synchronized (lock) {
                    if (cancelled || failed) {
                        return;
                    }
                    demand = (demand == Long.MAX_VALUE || n > Long.MAX_VALUE - demand)
                            ? Long.MAX_VALUE : demand + n;
                    maybeGrantCapacityLocked();
                }
                scheduleDrain();
            }

            @Override
            public void cancel() {
                cancelFromSubscriber();
            }
        }

        private static HttpClient.Version extractVersion(org.apache.hc.core5.http.HttpResponse response,
                                                         HttpContext ctx) {
            ProtocolVersion pv = response.getVersion();
            if (pv == null && ctx != null) {
                pv = ctx.getProtocolVersion();
            }
            if (pv != null && pv.getMajor() >= 2) {
                return HttpClient.Version.HTTP_2;
            }
            return HttpClient.Version.HTTP_1_1;
        }

        private static IOException unwrapDecisionError(Throwable t) {
            if (t instanceof IOException) {
                return (IOException) t;
            }
            if (t instanceof java.io.UncheckedIOException && t.getCause() != null) {
                return (IOException) t.getCause();
            }
            return new IOException(t);
        }

        private static Throwable unwrap(Throwable t) {
            Throwable cur = t;
            while ((cur instanceof CompletionException || cur instanceof ExecutionException) && cur.getCause() != null) {
                cur = cur.getCause();
            }
            return cur;
        }
    }

    /** Zero-thread non-blocking byte-array entity producer. */
    private static final class ByteArrayEntityProducer implements AsyncEntityProducer {
        private final byte[] data;
        private final int offset;
        private final int length;
        private final String contentType;
        private ByteBuffer buffer;

        ByteArrayEntityProducer(byte[] data, int offset, int length, String contentType) {
            this.data = data;
            this.offset = offset;
            this.length = length;
            this.contentType = contentType;
            this.buffer = ByteBuffer.wrap(data, offset, length);
        }

        @Override public boolean isRepeatable() { return true; }
        @Override public long getContentLength() { return length; }
        @Override public String getContentType() { return contentType; }
        @Override public String getContentEncoding() { return null; }
        @Override public boolean isChunked() { return false; }
        @Override public Set<String> getTrailerNames() { return Collections.emptySet(); }
        @Override public int available() { return buffer.remaining(); }

        @Override
        public void produce(DataStreamChannel channel) throws IOException {
            if (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            if (!buffer.hasRemaining()) {
                channel.endStream();
            }
        }

        @Override public void failed(Exception cause) {}

        @Override
        public void releaseResources() {
            buffer = ByteBuffer.wrap(data, offset, length);
        }
    }

    /** Incremental non-buffering FileChannel entity producer for file uploads. */
    private static final class FileEntityProducer implements AsyncEntityProducer {
        private final Path path;
        private final long length;
        private final String contentType;
        private final ByteBuffer buffer = ByteBuffer.allocate(STREAM_CHUNK_BYTES);
        private FileChannel channel;
        private boolean eof;

        FileEntityProducer(Path path, long length, String contentType) {
            this.path = path;
            this.length = length;
            this.contentType = contentType;
            buffer.flip(); // initially empty
        }

        @Override public boolean isRepeatable() { return true; }
        @Override public long getContentLength() { return length; }
        @Override public String getContentType() { return contentType; }
        @Override public String getContentEncoding() { return null; }
        @Override public boolean isChunked() { return length < 0; }
        @Override public Set<String> getTrailerNames() { return Collections.emptySet(); }
        @Override public int available() { return eof ? buffer.remaining() : Math.max(1, buffer.remaining()); }

        @Override
        public void produce(DataStreamChannel out) throws IOException {
            if (channel == null && !eof) {
                channel = FileChannel.open(path, StandardOpenOption.READ);
            }
            if (!buffer.hasRemaining() && !eof) {
                buffer.clear();
                int read = channel.read(buffer);
                if (read < 0) {
                    eof = true;
                    closeChannel();
                }
                buffer.flip();
            }
            if (buffer.hasRemaining()) {
                out.write(buffer);
            }
            if (eof && !buffer.hasRemaining()) {
                out.endStream();
            }
        }

        @Override
        public void failed(Exception cause) {
            closeChannel();
        }

        @Override
        public void releaseResources() {
            closeChannel();
            buffer.clear();
            buffer.flip();
            eof = false;
        }

        private void closeChannel() {
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException ignored) {
                }
                channel = null;
            }
        }
    }

    /**
     * Bounded off-reactor streaming bridge for blocking {@link InputStream}-backed request bodies
     * (such as {@code BodyPublishers.ofInputStream} and {@link MultipartBody}).
     */
    private static final class InputStreamEntityProducer implements AsyncEntityProducer {
        private static final ByteBuffer EOF_SENTINEL = ByteBuffer.allocate(0);
        private final HttpRequest.BodyPublisher publisher;
        private final long length;
        private final String contentType;
        private final ExecutorService pumpExecutor;
        private final BlockingQueue<ByteBuffer> queue = new ArrayBlockingQueue<>(STREAM_UPLOAD_QUEUE_SLOTS + 2);
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicReference<Throwable> readError = new AtomicReference<>();
        private final AtomicReference<DataStreamChannel> streamChannel = new AtomicReference<>();
        private volatile InputStream activeStream;
        private volatile Future<?> pumpTask;
        private ByteBuffer current;
        private boolean eof;

        InputStreamEntityProducer(HttpRequest.BodyPublisher publisher, long length,
                                  String contentType, ExecutorService pumpExecutor) {
            this.publisher = publisher;
            this.length = length;
            this.contentType = contentType;
            this.pumpExecutor = pumpExecutor;
        }

        @Override public boolean isRepeatable() { return false; }
        @Override public long getContentLength() { return length; }
        @Override public String getContentType() { return contentType; }
        @Override public String getContentEncoding() { return null; }
        @Override public boolean isChunked() { return length < 0; }
        @Override public Set<String> getTrailerNames() { return Collections.emptySet(); }

        @Override
        public int available() {
            if (current != null && current.hasRemaining()) {
                return current.remaining();
            }
            ByteBuffer peek = queue.peek();
            if (peek == EOF_SENTINEL) {
                return 0;
            }
            return peek != null ? peek.remaining() : 0;
        }

        @Override
        public void produce(DataStreamChannel channel) throws IOException {
            streamChannel.set(channel);
            ensureStarted();

            while (true) {
                if (current == null || !current.hasRemaining()) {
                    ByteBuffer next = queue.poll();
                    if (next == null) {
                        Throwable err = readError.get();
                        if (err != null) {
                            throw err instanceof IOException ? (IOException) err : new IOException(err);
                        }
                        return;
                    }
                    if (next == EOF_SENTINEL) {
                        Throwable err = readError.get();
                        if (err != null) {
                            throw err instanceof IOException ? (IOException) err : new IOException(err);
                        }
                        eof = true;
                        channel.endStream();
                        return;
                    }
                    current = next;
                }
                int written = channel.write(current);
                if (written == 0 && current.hasRemaining()) {
                    return;
                }
            }
        }

        private void ensureStarted() {
            if (started.compareAndSet(false, true)) {
                pumpTask = pumpExecutor.submit(this::pumpLoop);
            }
        }

        private void pumpLoop() {
            InputStream in = null;
            try {
                in = publisher.openStream();
                if (in == null) {
                    throw new IOException("Null request body stream");
                }
                activeStream = in;
                byte[] buf = new byte[STREAM_CHUNK_BYTES];
                while (!cancelled.get()) {
                    int n = in.read(buf);
                    if (n < 0) {
                        break;
                    }
                    if (n == 0) {
                        continue;
                    }
                    ByteBuffer chunk = ByteBuffer.wrap(Arrays.copyOf(buf, n));
                    while (!cancelled.get()) {
                        if (queue.offer(chunk, 100, TimeUnit.MILLISECONDS)) {
                            requestChannelOutput();
                            break;
                        }
                    }
                }
            } catch (Throwable t) {
                if (!cancelled.get()) {
                    readError.compareAndSet(null, t);
                }
            } finally {
                closeQuietly(in);
                activeStream = null;
                queue.offer(EOF_SENTINEL);
                requestChannelOutput();
            }
        }

        private void requestChannelOutput() {
            DataStreamChannel ch = streamChannel.get();
            if (ch != null) {
                ch.requestOutput();
            }
        }

        @Override
        public void failed(Exception cause) {
            releaseResources();
        }

        @Override
        public void releaseResources() {
            if (cancelled.compareAndSet(false, true)) {
                Future<?> t = pumpTask;
                if (t != null) {
                    t.cancel(true);
                }
                closeQuietly(activeStream);
                queue.clear();
            }
        }

        private static void closeQuietly(Closeable c) {
            if (c != null) {
                try {
                    c.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    /** Direct non-blocking {@link Flow.Publisher} entity producer with demand backpressure. */
    private static final class FlowPublisherEntityProducer implements AsyncEntityProducer {
        private final Flow.Publisher<? extends ByteBuffer> publisher;
        private final long length;
        private final String contentType;
        private final Object lock = new Object();
        private final Deque<ByteBuffer> queue = new ArrayDeque<>();
        private final AtomicBoolean subscribed = new AtomicBoolean();
        private Flow.Subscription subscription;
        private DataStreamChannel streamChannel;
        private boolean completed;
        private boolean cancelled;
        private Throwable error;
        private boolean demandInFlight;

        FlowPublisherEntityProducer(Flow.Publisher<? extends ByteBuffer> publisher, long length, String contentType) {
            this.publisher = publisher;
            this.length = length;
            this.contentType = contentType;
        }

        @Override public boolean isRepeatable() { return false; }
        @Override public long getContentLength() { return length; }
        @Override public String getContentType() { return contentType; }
        @Override public String getContentEncoding() { return null; }
        @Override public boolean isChunked() { return length < 0; }
        @Override public Set<String> getTrailerNames() { return Collections.emptySet(); }

        @Override
        public int available() {
            synchronized (lock) {
                ByteBuffer head = queue.peekFirst();
                return head != null ? head.remaining() : 0;
            }
        }

        @Override
        public void produce(DataStreamChannel channel) throws IOException {
            synchronized (lock) {
                this.streamChannel = channel;
            }
            ensureSubscribed();

            while (true) {
                ByteBuffer buf = null;
                boolean endNow = false;
                Throwable err = null;
                boolean requestMore = false;
                Flow.Subscription sub;

                synchronized (lock) {
                    if (error != null) {
                        err = error;
                    } else if (!queue.isEmpty()) {
                        buf = queue.peekFirst();
                    } else if (completed) {
                        buf = null;
                        endNow = true;
                    } else {
                        buf = null;
                        if (subscription != null && !demandInFlight && !cancelled) {
                            demandInFlight = true;
                            requestMore = true;
                        }
                    }
                    sub = subscription;
                }

                if (err != null) {
                    throw err instanceof IOException ? (IOException) err : new IOException(err);
                }
                if (endNow) {
                    channel.endStream();
                    return;
                }
                if (buf == null) {
                    if (requestMore && sub != null) {
                        sub.request(1);
                    }
                    return;
                }

                int written = channel.write(buf);
                boolean consumed = !buf.hasRemaining();
                if (consumed) {
                    synchronized (lock) {
                        queue.pollFirst();
                        if (queue.isEmpty() && !completed && subscription != null && !demandInFlight && !cancelled) {
                            demandInFlight = true;
                            requestMore = true;
                            sub = subscription;
                        }
                    }
                    if (requestMore && sub != null) {
                        sub.request(1);
                    }
                } else if (written == 0) {
                    return;
                }
            }
        }

        private void ensureSubscribed() {
            if (!subscribed.compareAndSet(false, true)) {
                return;
            }
            publisher.subscribe(new Flow.Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(Flow.Subscription s) {
                    boolean cancelImmediately;
                    synchronized (lock) {
                        if (subscription != null || cancelled) {
                            cancelImmediately = true;
                        } else {
                            subscription = s;
                            demandInFlight = true;
                            cancelImmediately = false;
                        }
                    }
                    if (cancelImmediately) {
                        s.cancel();
                    } else {
                        s.request(1);
                    }
                }

                @Override
                public void onNext(ByteBuffer item) {
                    Objects.requireNonNull(item, "ByteBuffer");
                    DataStreamChannel ch;
                    boolean askMore = false;
                    Flow.Subscription sub;
                    synchronized (lock) {
                        demandInFlight = false;
                        if (cancelled) {
                            return;
                        }
                        if (item.hasRemaining()) {
                            byte[] copy = new byte[item.remaining()];
                            item.slice().get(copy);
                            queue.addLast(ByteBuffer.wrap(copy));
                        } else if (subscription != null) {
                            demandInFlight = true;
                            askMore = true;
                        }
                        ch = streamChannel;
                        sub = subscription;
                    }
                    if (askMore && sub != null) {
                        sub.request(1);
                    }
                    if (ch != null) {
                        ch.requestOutput();
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    DataStreamChannel ch;
                    synchronized (lock) {
                        error = throwable;
                        ch = streamChannel;
                    }
                    if (ch != null) {
                        ch.requestOutput();
                    }
                }

                @Override
                public void onComplete() {
                    DataStreamChannel ch;
                    synchronized (lock) {
                        completed = true;
                        ch = streamChannel;
                    }
                    if (ch != null) {
                        ch.requestOutput();
                    }
                }
            });
        }

        @Override
        public void failed(Exception cause) {
            releaseResources();
        }

        @Override
        public void releaseResources() {
            Flow.Subscription sub;
            synchronized (lock) {
                cancelled = true;
                sub = subscription;
                queue.clear();
            }
            if (sub != null) {
                sub.cancel();
            }
        }
    }
}
