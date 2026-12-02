package io.github.estacyl.http;

import java.io.*;
import java.lang.reflect.Constructor;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * Modern Java 8+ HTTP/1.1, HTTP/2, and WebSocket client modeled after Java 21 {@code java.net.http.HttpClient}.
 */
public final class HttpClient implements Closeable {
    private static final int MAX_REDIRECTS = 5;

    /** HTTP protocol version preference and negotiated response protocol. */
    public enum Version {
        HTTP_1_1,
        HTTP_2
    }

    /** Automatic HTTP redirection policy. */
    public enum Redirect {
        NEVER,
        ALWAYS,
        NORMAL
    }

    private final Version version;
    private final Redirect followRedirects;
    private final Duration connectTimeout;
    private final Duration readTimeout;
    private final long maxResponseBytes;
    private final int maxConnections;
    private final int maxConnectionsPerRoute;
    private final int asyncThreads;
    private final int priority;
    private final boolean allowPlainHttp;
    private final CookieHandler cookieHandler;
    private final ProxySelector proxySelector;
    private final SSLContext sslContext;
    private final SSLParameters sslParameters;
    private final Authenticator authenticator;
    private final InetAddress localAddress;
    private final Executor userExecutor;
    private final Executor callbackExecutor;
    private final ExecutorService ownedExecutor;
    private final ScheduledExecutorService scheduler;
    private final RetryPolicy retries;
    private final List<HttpInterceptor> interceptors;
    private final InternalHttpTransport transport;
    private final InternalWebSocketTransport webSocketTransport;

    private final AtomicBoolean shutdownRequested = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean terminated = new AtomicBoolean();
    private final CountDownLatch terminatedLatch = new CountDownLatch(1);
    private final Set<CompletableFuture<?>> inFlight = ConcurrentHashMap.newKeySet();
    private final Set<WebSocket> activeWebSockets = ConcurrentHashMap.newKeySet();

    public HttpClient() {
        this(new Builder());
    }

    public static HttpClient newHttpClient() {
        return new HttpClient();
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    private HttpClient(Builder b) {
        this.version = b.version;
        this.followRedirects = b.followRedirects;
        this.connectTimeout = b.connectTimeout;
        this.readTimeout = b.readTimeout;
        this.maxResponseBytes = b.maxResponseBytes;
        this.maxConnections = b.maxConnections;
        this.maxConnectionsPerRoute = b.maxConnectionsPerRoute > 0 ? b.maxConnectionsPerRoute : b.maxConnections;
        this.asyncThreads = b.asyncThreads;
        this.priority = b.priority;
        this.allowPlainHttp = b.allowPlainHttp;
        this.cookieHandler = b.cookieHandler != null ? b.cookieHandler : (b.cookies ? new CookieManager() : null);
        this.proxySelector = b.proxySelector;
        this.sslContext = b.sslContext != null ? b.sslContext : defaultSslContext();
        this.sslParameters = b.sslParameters != null ? copySslParameters(b.sslParameters) : this.sslContext.getDefaultSSLParameters();
        this.authenticator = b.authenticator;
        this.localAddress = b.localAddress;
        this.retries = b.retries;
        this.interceptors = Collections.unmodifiableList(new ArrayList<>(b.interceptors));
        this.userExecutor = b.executor;

        if (b.executor == null) {
            ThreadPoolExecutor pool = new ThreadPoolExecutor(
                    b.asyncThreads,
                    Math.max(b.asyncThreads, b.maxConnections),
                    60L,
                    TimeUnit.SECONDS,
                    new LinkedBlockingQueue<>(Math.max(256, b.maxConnections * 16)),
                    daemonThreadFactory("estacyl-http-worker"));
            pool.allowCoreThreadTimeOut(true);
            this.ownedExecutor = pool;
            this.callbackExecutor = pool;
        } else {
            this.ownedExecutor = null;
            this.callbackExecutor = b.executor;
        }

        this.scheduler = Executors.newSingleThreadScheduledExecutor(daemonThreadFactory("estacyl-http-timer"));
        if (this.scheduler instanceof ScheduledThreadPoolExecutor) {
            ((ScheduledThreadPoolExecutor) this.scheduler).setRemoveOnCancelPolicy(true);
        }

        InternalHttpTransport.Config config = new InternalHttpTransport.Config(
                this.version,
                this.connectTimeout,
                this.readTimeout,
                this.maxResponseBytes,
                this.maxConnections,
                this.maxConnectionsPerRoute,
                Math.max(1, Math.min(b.asyncThreads, Runtime.getRuntime().availableProcessors())),
                this.sslContext,
                b.sslContext != null,
                copySslParameters(this.sslParameters),
                this.proxySelector,
                this.localAddress,
                this.callbackExecutor);
        this.transport = createHttpTransport(config);
        this.webSocketTransport = createWebSocketTransport();
    }

    public Optional<CookieHandler> cookieHandler() {
        return Optional.ofNullable(cookieHandler);
    }

    public Optional<Duration> connectTimeout() {
        return Optional.ofNullable(connectTimeout);
    }

    public Redirect followRedirects() {
        return followRedirects;
    }

    public Optional<ProxySelector> proxy() {
        return Optional.ofNullable(proxySelector);
    }

    public SSLContext sslContext() {
        return sslContext;
    }

    public SSLParameters sslParameters() {
        return copySslParameters(sslParameters);
    }

    public Optional<Authenticator> authenticator() {
        return Optional.ofNullable(authenticator);
    }

    public Version version() {
        return version;
    }

    public Optional<Executor> executor() {
        return Optional.ofNullable(userExecutor);
    }

    /** Convenience method preserved for 0.3.0 compatibility. */
    public HttpResponse<byte[]> execute(HttpRequest request) throws IOException {
        return send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    /**
     * Sends the given request synchronously.
     * Interrupting the calling thread cancels the in-flight request and throws {@link InterruptedIOException}.
     */
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(handler, "handler");
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Request interrupted");
        }
        CompletableFuture<HttpResponse<T>> future = sendAsync(request, handler);
        try {
            return future.get();
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Request interrupted");
        } catch (CancellationException e) {
            throw new InterruptedIOException("Request cancelled");
        } catch (ExecutionException e) {
            Throwable cause = unwrap(e);
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IOException(cause);
        }
    }

    /**
     * Sends the given request asynchronously using non-blocking transport I/O.
     */
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(handler, "handler");
        ExchangeFuture<HttpResponse<T>> result = new ExchangeFuture<>();
        if (shutdownRequested.get() || closed.get()) {
            result.completeExceptionally(new IOException("HTTP client is closed"));
            return result;
        }
        inFlight.add(result);
        result.whenComplete((v, e) -> {
            inFlight.remove(result);
            checkGracefulTermination();
        });
        if (shutdownRequested.get() || closed.get()) {
            result.completeExceptionally(new IOException("HTTP client is closed"));
            return result;
        }

        HttpRequest effectiveRequest = request;
        try {
            for (HttpInterceptor interceptor : interceptors) {
                effectiveRequest = Objects.requireNonNull(
                        interceptor.onRequest(effectiveRequest),
                        "Interceptor returned null request");
            }
            validateRequestPolicy(effectiveRequest);
        } catch (Throwable t) {
            result.completeExceptionally(t);
            return result;
        }

        Duration requestDeadline = effectiveRequest.timeout().orElse(readTimeout);
        long deadlineNanos = System.nanoTime() + requestDeadline.toNanos();
        ScheduledFuture<?> timer = scheduler.schedule(
                () -> result.timeout(new HttpTimeoutException("Request timed out after " + requestDeadline.toMillis() + " ms")),
                requestDeadline.toMillis(),
                TimeUnit.MILLISECONDS);
        result.attachTimer(timer);

        executeAttempt(effectiveRequest, handler, result, null, 0, 1, false, deadlineNanos);
        return result;
    }

    private <T> void executeAttempt(final HttpRequest currentRequest,
                                    final HttpResponse.BodyHandler<T> handler,
                                    final ExchangeFuture<HttpResponse<T>> outer,
                                    final HttpResponse<T> previousResponse,
                                    final int redirectCount,
                                    final int retryAttempt,
                                    final boolean authAttempted,
                                    final long deadlineNanos) {
        if (outer.isDone()) {
            return;
        }
        if (closed.get()) {
            outer.completeExceptionally(new IOException("HTTP client is closed"));
            return;
        }
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
            outer.timeout(new HttpTimeoutException("Request timed out"));
            return;
        }

        final Map<String, List<String>> effectiveHeaders = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, List<String>> e : currentRequest.headers().map().entrySet()) {
            effectiveHeaders.put(e.getKey(), new ArrayList<>(e.getValue()));
        }
        if (cookieHandler != null) {
            try {
                Map<String, List<String>> cookieHeaders = cookieHandler.get(currentRequest.uri(), effectiveHeaders);
                if (cookieHeaders != null) {
                    for (Map.Entry<String, List<String>> e : cookieHeaders.entrySet()) {
                        if (e.getKey() == null || e.getValue() == null || e.getValue().isEmpty()) {
                            continue;
                        }
                        if ("Cookie".equalsIgnoreCase(e.getKey()) || "Cookie2".equalsIgnoreCase(e.getKey())) {
                            List<String> target = effectiveHeaders.computeIfAbsent(e.getKey(), k -> new ArrayList<>());
                            for (String val : e.getValue()) {
                                if (val != null && !val.isEmpty()) {
                                    HttpHeaders.validateTokenAndValue(e.getKey(), val);
                                    target.add(val);
                                }
                            }
                        }
                    }
                }
            } catch (Throwable t) {
                outer.completeExceptionally(t instanceof IOException ? t : new IOException("CookieHandler.get failed", t));
                return;
            }
        }

        final Version effectiveVersion = currentRequest.version().orElse(this.version);
        final AtomicReference<Action> decidedAction = new AtomicReference<>(Action.DELIVER);
        final AtomicReference<HttpRequest> nextRequestRef = new AtomicReference<>();

        Duration remainingDuration = Duration.ofMillis(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
        CompletableFuture<HttpResponse<T>> single = transport.executeSingle(
                currentRequest,
                effectiveVersion,
                effectiveHeaders,
                remainingDuration,
                info -> {
                    if (cookieHandler != null) {
                        cookieHandler.put(currentRequest.uri(), info.headers().map());
                    }
                    int status = info.statusCode();
                    boolean hasRetryAfter = info.headers().containsKey("Retry-After");
                    if (retries.shouldRetry(currentRequest, status, hasRetryAfter, retryAttempt)) {
                        decidedAction.set(Action.RETRY);
                        return null;
                    }
                    HttpRequest redirectReq = computeRedirect(currentRequest, status, info.headers(), redirectCount);
                    if (redirectReq != null) {
                        decidedAction.set(Action.REDIRECT);
                        nextRequestRef.set(redirectReq);
                        return null;
                    }
                    if (!authAttempted && authenticator != null && status == 401) {
                        HttpRequest authed = computeAuthenticatedRequest(currentRequest, info.headers());
                        if (authed != null) {
                            decidedAction.set(Action.AUTHENTICATE);
                            nextRequestRef.set(authed);
                            return null;
                        }
                    }
                    for (HttpInterceptor interceptor : interceptors) {
                        interceptor.onResponse(currentRequest, status, info.headers());
                    }
                    return handler.apply(info);
                });

        outer.attachCurrent(single);

        single.whenComplete((rawResponse, error) -> {
            if (error != null) {
                Throwable unwrapped = unwrap(error);
                if (!outer.isDone()) {
                    outer.completeExceptionally(unwrapped);
                }
                return;
            }
            if (outer.isDone()) {
                closeBodyQuietly(rawResponse);
                return;
            }

            Action action = decidedAction.get();
            if (action == Action.RETRY) {
                Duration delay = retries.delay();
                long delayMs = delay.toMillis();
                if (delayMs <= 0L) {
                    executeAttempt(currentRequest, handler, outer, previousResponse,
                            redirectCount, retryAttempt + 1, authAttempted, deadlineNanos);
                } else {
                    ScheduledFuture<?> retryTask = scheduler.schedule(
                            () -> executeAttempt(currentRequest, handler, outer, previousResponse,
                                    redirectCount, retryAttempt + 1, authAttempted, deadlineNanos),
                            delayMs, TimeUnit.MILLISECONDS);
                    outer.attachRetry(retryTask);
                }
                return;
            }
            if (action == Action.REDIRECT) {
                HttpRequest nextReq = nextRequestRef.get();
                HttpResponse<T> prev = new HttpResponse<>(
                        rawResponse.statusCode(),
                        currentRequest,
                        currentRequest.uri(),
                        rawResponse.headers(),
                        null,
                        rawResponse.version(),
                        rawResponse.sslSession().orElse(null),
                        previousResponse);
                executeAttempt(nextReq, handler, outer, prev, redirectCount + 1, 1, false, deadlineNanos);
                return;
            }
            if (action == Action.AUTHENTICATE) {
                HttpRequest authed = nextRequestRef.get();
                HttpResponse<T> prev = new HttpResponse<>(
                        rawResponse.statusCode(),
                        currentRequest,
                        currentRequest.uri(),
                        rawResponse.headers(),
                        null,
                        rawResponse.version(),
                        rawResponse.sslSession().orElse(null),
                        previousResponse);
                executeAttempt(authed, handler, outer, prev, redirectCount, retryAttempt, true, deadlineNanos);
                return;
            }

            HttpResponse<T> finalResponse = new HttpResponse<>(
                    rawResponse.statusCode(),
                    currentRequest,
                    currentRequest.uri(),
                    rawResponse.headers(),
                    rawResponse.body(),
                    rawResponse.version(),
                    rawResponse.sslSession().orElse(null),
                    previousResponse);
            if (!outer.complete(finalResponse)) {
                closeBodyQuietly(finalResponse);
            }
        });
    }

    private enum Action {
        DELIVER, RETRY, REDIRECT, AUTHENTICATE
    }

    private void validateRequestPolicy(HttpRequest request) throws IOException {
        if (!allowPlainHttp && !"https".equalsIgnoreCase(request.uri().getScheme())) {
            throw new IOException("Plain HTTP is disabled");
        }
        if (cookieHandler != null && "TRACE".equalsIgnoreCase(request.method())) {
            throw new IOException("TRACE is disabled when cookies are enabled");
        }
    }

    private HttpRequest computeRedirect(HttpRequest current, int status, HttpHeaders headers, int redirectCount)
            throws IOException {
        if (followRedirects == Redirect.NEVER) {
            return null;
        }
        if (status != 301 && status != 302 && status != 303 && status != 307 && status != 308) {
            return null;
        }
        Optional<String> locationOpt = headers.firstValue("Location");
        if (!locationOpt.isPresent() || locationOpt.get().trim().isEmpty()) {
            return null;
        }
        if (redirectCount >= MAX_REDIRECTS) {
            throw new IOException("Too many redirects (max " + MAX_REDIRECTS + ")");
        }
        URI target;
        try {
            target = current.uri().resolve(locationOpt.get().trim());
        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid redirect Location header", e);
        }
        String targetScheme = target.getScheme();
        if (!("http".equalsIgnoreCase(targetScheme) || "https".equalsIgnoreCase(targetScheme))
                || target.getHost() == null || target.getRawUserInfo() != null) {
            throw new IOException("Disallowed redirect target URI");
        }
        if (target.getRawFragment() != null) {
            try {
                target = new URI(target.getScheme(), target.getRawAuthority(), target.getRawPath(), target.getRawQuery(), null);
            } catch (URISyntaxException e) {
                throw new IOException("Invalid redirect URI", e);
            }
        }
        if (followRedirects == Redirect.NORMAL
                && "https".equalsIgnoreCase(current.uri().getScheme())
                && "http".equalsIgnoreCase(targetScheme)) {
            return null;
        }
        if (!allowPlainHttp && !"https".equalsIgnoreCase(targetScheme)) {
            throw new IOException("Plain HTTP is disabled");
        }

        String method = current.method();
        HttpRequest.BodyPublisher body = current.bodyPublisher();
        boolean dropBody = false;
        if (status == 303 && !"GET".equalsIgnoreCase(method) && !"HEAD".equalsIgnoreCase(method)) {
            method = "GET";
            body = null;
            dropBody = true;
        } else if ((status == 301 || status == 302) && "POST".equalsIgnoreCase(method)) {
            method = "GET";
            body = null;
            dropBody = true;
        } else if (status == 307 || status == 308) {
            if (body != null && body != HttpRequest.BodyPublishers.EMPTY && !body.isRepeatable()) {
                return null;
            }
        }

        final boolean sameOrigin = sameOrigin(current.uri(), target);
        final boolean stripContentHeaders = dropBody;
        HttpRequest.Builder next = HttpRequest.newBuilder(target);
        if (current.timeout().isPresent()) {
            next.timeout(current.timeout().get());
        }
        if (current.version().isPresent()) {
            next.version(current.version().get());
        }
        next.expectContinue(current.expectContinue());
        if (body == null) {
            next.method(method);
        } else {
            next.method(method, body);
        }
        for (Map.Entry<String, List<String>> e : current.headers().map().entrySet()) {
            String name = e.getKey();
            if (!sameOrigin && ("Authorization".equalsIgnoreCase(name)
                    || "Proxy-Authorization".equalsIgnoreCase(name)
                    || "Cookie".equalsIgnoreCase(name))) {
                continue;
            }
            if (stripContentHeaders && ("Content-Type".equalsIgnoreCase(name)
                    || "Content-Encoding".equalsIgnoreCase(name)
                    || "Content-Language".equalsIgnoreCase(name)
                    || "Content-Location".equalsIgnoreCase(name))) {
                continue;
            }
            for (String v : e.getValue()) {
                next.header(name, v);
            }
        }
        return next.build();
    }

    private HttpRequest computeAuthenticatedRequest(HttpRequest current, HttpHeaders responseHeaders) {
        if (current.headers().containsKey("Authorization")) {
            return null;
        }
        if (current.bodyPublisher() != null
                && current.bodyPublisher() != HttpRequest.BodyPublishers.EMPTY
                && !current.bodyPublisher().isRepeatable()) {
            return null;
        }
        List<String> challenges = responseHeaders.allValues("WWW-Authenticate");
        String realm = null;
        boolean basicFound = false;
        for (String challenge : challenges) {
            String trimmed = challenge.trim();
            if (trimmed.regionMatches(true, 0, "Basic", 0, 5)
                    && (trimmed.length() == 5 || Character.isWhitespace(trimmed.charAt(5)))) {
                basicFound = true;
                int idx = trimmed.toLowerCase(Locale.ROOT).indexOf("realm=");
                if (idx >= 0) {
                    String rest = trimmed.substring(idx + 6).trim();
                    if (rest.startsWith("\"")) {
                        int end = rest.indexOf('"', 1);
                        if (end > 1) {
                            realm = rest.substring(1, end);
                        }
                    } else {
                        int end = rest.indexOf(',');
                        realm = end > 0 ? rest.substring(0, end).trim() : rest;
                    }
                }
                break;
            }
        }
        if (!basicFound) {
            return null;
        }
        URI uri = current.uri();
        int port = effectivePort(uri);
        URL url;
        try {
            url = uri.toURL();
        } catch (MalformedURLException e) {
            return null;
        }
        PasswordAuthentication pa = invokeAuthenticator(
                authenticator, uri.getHost(), null, port, uri.getScheme(), realm, "Basic", url,
                Authenticator.RequestorType.SERVER);
        if (pa == null || pa.getUserName() == null || pa.getPassword() == null) {
            return null;
        }
        String raw = pa.getUserName() + ":" + new String(pa.getPassword());
        String token = Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return HttpRequest.newBuilder(current, (k, v) -> true)
                .setHeader("Authorization", "Basic " + token)
                .build();
    }

    private static volatile java.lang.reflect.Method auth9Method;
    private static volatile boolean auth9Checked;

    private static PasswordAuthentication invokeAuthenticator(
            Authenticator auth,
            String host,
            InetAddress addr,
            int port,
            String protocol,
            String prompt,
            String scheme,
            URL url,
            Authenticator.RequestorType reqType) {
        if (!auth9Checked) {
            try {
                auth9Method = Authenticator.class.getMethod(
                        "requestPasswordAuthentication",
                        Authenticator.class, String.class, InetAddress.class, int.class,
                        String.class, String.class, String.class, URL.class,
                        Authenticator.RequestorType.class);
            } catch (NoSuchMethodException ignored) {
                auth9Method = null;
            }
            auth9Checked = true;
        }
        java.lang.reflect.Method m = auth9Method;
        if (m != null) {
            try {
                return (PasswordAuthentication) m.invoke(null, auth, host, addr, port, protocol, prompt, scheme, url, reqType);
            } catch (Exception e) {
                return null;
            }
        }
        // Java 8 fallback: populate requesting fields on the Authenticator instance and call getPasswordAuthentication.
        synchronized (auth) {
            try {
                setField(auth, "requestingHost", host);
                setField(auth, "requestingSite", addr);
                setField(auth, "requestingPort", port);
                setField(auth, "requestingProtocol", protocol);
                setField(auth, "requestingPrompt", prompt);
                setField(auth, "requestingScheme", scheme);
                setField(auth, "requestingURL", url);
                setField(auth, "requestingAuthType", reqType);
                java.lang.reflect.Method getPa = Authenticator.class.getDeclaredMethod("getPasswordAuthentication");
                getPa.setAccessible(true);
                return (PasswordAuthentication) getPa.invoke(auth);
            } catch (Exception e) {
                return null;
            }
        }
    }

    private static void setField(Authenticator auth, String name, Object value) throws Exception {
        java.lang.reflect.Field f = Authenticator.class.getDeclaredField(name);
        f.setAccessible(true);
        f.set(auth, value);
    }

    static boolean sameOrigin(URI a, URI b) {
        return a.getScheme().equalsIgnoreCase(b.getScheme())
                && a.getHost().equalsIgnoreCase(b.getHost())
                && effectivePort(a) == effectivePort(b);
    }

    static int effectivePort(URI uri) {
        if (uri.getPort() > 0) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) || "wss".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    /**
     * Creates a new {@link WebSocket.Builder} bound to this client's TLS, proxy, cookie, and timeout configuration.
     */
    public WebSocket.Builder newWebSocketBuilder() {
        return new WebSocketBuilderImpl();
    }

    private final class WebSocketBuilderImpl implements WebSocket.Builder {
        private final Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        private final List<String> subprotocols = new ArrayList<>();
        private Duration wsConnectTimeout = connectTimeout;

        @Override
        public WebSocket.Builder header(String name, String value) {
            HttpHeaders.validateWebSocketHeader(name, value);
            headers.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
            return this;
        }

        @Override
        public WebSocket.Builder connectTimeout(Duration timeout) {
            this.wsConnectTimeout = HttpRequest.positive(timeout);
            return this;
        }

        @Override
        public WebSocket.Builder subprotocols(String mostPreferred, String... lesserPreferred) {
            Objects.requireNonNull(mostPreferred, "mostPreferred");
            Objects.requireNonNull(lesserPreferred, "lesserPreferred");
            List<String> candidate = new ArrayList<>(1 + lesserPreferred.length);
            Set<String> seen = new HashSet<>();
            addValidatedSubprotocol(mostPreferred, candidate, seen);
            for (String p : lesserPreferred) {
                addValidatedSubprotocol(p, candidate, seen);
            }
            subprotocols.clear();
            subprotocols.addAll(candidate);
            return this;
        }

        private void addValidatedSubprotocol(String protocol, List<String> target, Set<String> seen) {
            Objects.requireNonNull(protocol, "subprotocol");
            if (protocol.isEmpty() || !HttpHeaders.TOKEN.matcher(protocol).matches()) {
                throw new IllegalArgumentException("Invalid WebSocket subprotocol: " + protocol);
            }
            if (!seen.add(protocol)) {
                throw new IllegalArgumentException("Duplicate WebSocket subprotocol: " + protocol);
            }
            target.add(protocol);
        }

        @Override
        public CompletableFuture<WebSocket> buildAsync(URI uri, WebSocket.Listener listener) {
            Objects.requireNonNull(uri, "uri");
            Objects.requireNonNull(listener, "listener");
            String scheme = uri.getScheme();
            if (!("ws".equalsIgnoreCase(scheme) || "wss".equalsIgnoreCase(scheme))
                    || uri.getHost() == null
                    || uri.getRawUserInfo() != null
                    || uri.getRawFragment() != null
                    || uri.getPort() > 65535
                    || uri.getPort() == 0) {
                throw new IllegalArgumentException("Expected WS(S) URI without credentials or fragment");
            }
            if (shutdownRequested.get() || closed.get()) {
                return failedFuture(new IOException("HTTP client is closed"));
            }
            if (!allowPlainHttp && !"wss".equalsIgnoreCase(scheme)) {
                return failedFuture(new IOException("Plain WebSocket (ws://) is disabled"));
            }

            Map<String, List<String>> headerCopy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            headers.forEach((k, v) -> headerCopy.put(k, Collections.unmodifiableList(new ArrayList<>(v))));
            List<String> protoCopy = Collections.unmodifiableList(new ArrayList<>(subprotocols));

            final AtomicReference<WebSocket> socketRef = new AtomicReference<>();
            CompletableFuture<WebSocket> future = webSocketTransport.connect(
                    uri,
                    headerCopy,
                    protoCopy,
                    wsConnectTimeout,
                    sslContext,
                    copySslParameters(sslParameters),
                    proxySelector,
                    cookieHandler,
                    callbackExecutor,
                    listener,
                    () -> {
                        WebSocket ws = socketRef.get();
                        if (ws != null) {
                            activeWebSockets.remove(ws);
                        }
                        checkGracefulTermination();
                    });

            inFlight.add(future);
            future.whenComplete((ws, err) -> {
                inFlight.remove(future);
                if (ws != null) {
                    socketRef.set(ws);
                    if (closed.get()) {
                        ws.abort();
                    } else {
                        activeWebSockets.add(ws);
                        if (closed.get()) {
                            activeWebSockets.remove(ws);
                            ws.abort();
                        }
                    }
                }
                checkGracefulTermination();
            });
            return future;
        }
    }

    /**
     * Initiates an orderly shutdown in which previously submitted operations are allowed to complete,
     * but no new requests or WebSockets will be accepted.
     */
    public void shutdown() {
        if (shutdownRequested.compareAndSet(false, true)) {
            checkGracefulTermination();
        }
    }

    /**
     * Attempts to cancel all in-flight operations, aborts active WebSockets, and terminates resources immediately.
     */
    public void shutdownNow() {
        shutdownRequested.set(true);
        if (closed.compareAndSet(false, true)) {
            for (CompletableFuture<?> task : inFlight) {
                task.cancel(true);
            }
            inFlight.clear();
            for (WebSocket ws : activeWebSockets) {
                try {
                    ws.abort();
                } catch (RuntimeException ignored) {
                }
            }
            activeWebSockets.clear();
            scheduler.shutdownNow();
            if (ownedExecutor != null) {
                ownedExecutor.shutdownNow();
            }
            transport.shutdownNow();
            markTerminated();
        }
    }

    public boolean isTerminated() {
        return terminated.get() && transport.isTerminated();
    }

    public boolean awaitTermination(Duration duration) throws InterruptedException {
        Objects.requireNonNull(duration, "duration");
        long nanos = duration.toNanos();
        long deadline = System.nanoTime() + nanos;
        if (!terminatedLatch.await(Math.max(0L, nanos), TimeUnit.NANOSECONDS)) {
            return false;
        }
        long rem = deadline - System.nanoTime();
        if (ownedExecutor != null && !ownedExecutor.isTerminated()) {
            if (!ownedExecutor.awaitTermination(Math.max(0L, rem), TimeUnit.NANOSECONDS)) {
                return false;
            }
            rem = deadline - System.nanoTime();
        }
        return transport.awaitTermination(Duration.ofNanos(Math.max(0L, rem)));
    }

    @Override
    public void close() throws IOException {
        shutdownNow();
        transport.close();
    }

    private void checkGracefulTermination() {
        if (shutdownRequested.get() && inFlight.isEmpty() && activeWebSockets.isEmpty()) {
            if (closed.compareAndSet(false, true)) {
                scheduler.shutdown();
                if (ownedExecutor != null) {
                    ownedExecutor.shutdown();
                }
                transport.initiateShutdown();
                markTerminated();
            }
        }
    }

    private void markTerminated() {
        if (terminated.compareAndSet(false, true)) {
            terminatedLatch.countDown();
        }
    }

    private static final class ExchangeFuture<T> extends CompletableFuture<T> {
        private CompletableFuture<?> currentAttempt;
        private ScheduledFuture<?> deadlineTimer;
        private ScheduledFuture<?> retryTimer;

        synchronized void attachTimer(ScheduledFuture<?> timer) {
            if (isDone()) {
                timer.cancel(false);
            } else {
                this.deadlineTimer = timer;
            }
        }

        synchronized void attachCurrent(CompletableFuture<?> attempt) {
            if (isDone()) {
                attempt.cancel(true);
            } else {
                this.currentAttempt = attempt;
            }
        }

        synchronized void attachRetry(ScheduledFuture<?> retry) {
            if (isDone()) {
                retry.cancel(false);
            } else {
                this.retryTimer = retry;
            }
        }

        void timeout(HttpTimeoutException ex) {
            if (completeExceptionally(ex)) {
                cancelInternals();
            }
        }

        @Override
        public boolean complete(T value) {
            boolean done = super.complete(value);
            if (done) {
                cancelTimers();
            }
            return done;
        }

        @Override
        public boolean completeExceptionally(Throwable ex) {
            boolean done = super.completeExceptionally(ex);
            if (done) {
                cancelInternals();
            }
            return done;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) {
                cancelInternals();
            }
            return cancelled;
        }

        private synchronized void cancelTimers() {
            if (deadlineTimer != null) {
                deadlineTimer.cancel(false);
                deadlineTimer = null;
            }
            if (retryTimer != null) {
                retryTimer.cancel(false);
                retryTimer = null;
            }
        }

        private synchronized void cancelInternals() {
            cancelTimers();
            if (currentAttempt != null) {
                currentAttempt.cancel(true);
                currentAttempt = null;
            }
        }
    }

    private static void closeBodyQuietly(HttpResponse<?> response) {
        if (response != null && response.body() instanceof AutoCloseable) {
            try {
                ((AutoCloseable) response.body()).close();
            } catch (Exception ignored) {
            }
        }
    }

    private static <T> CompletableFuture<T> failedFuture(Throwable error) {
        CompletableFuture<T> f = new CompletableFuture<>();
        f.completeExceptionally(error);
        return f;
    }

    private static Throwable unwrap(Throwable t) {
        Throwable cur = t;
        while ((cur instanceof CompletionException || cur instanceof ExecutionException) && cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur;
    }

    private static SSLContext defaultSslContext() {
        try {
            return SSLContext.getDefault();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Default SSLContext unavailable", e);
        }
    }

    static SSLParameters copySslParameters(SSLParameters src) {
        SSLParameters copy = new SSLParameters();
        if (src == null) {
            return copy;
        }
        if (src.getCipherSuites() != null) {
            copy.setCipherSuites(src.getCipherSuites().clone());
        }
        if (src.getProtocols() != null) {
            copy.setProtocols(src.getProtocols().clone());
        }
        if (src.getNeedClientAuth()) {
            copy.setNeedClientAuth(true);
        } else if (src.getWantClientAuth()) {
            copy.setWantClientAuth(true);
        }
        copy.setEndpointIdentificationAlgorithm(src.getEndpointIdentificationAlgorithm());
        copy.setAlgorithmConstraints(src.getAlgorithmConstraints());
        if (src.getSNIMatchers() != null) {
            copy.setSNIMatchers(new ArrayList<>(src.getSNIMatchers()));
        }
        if (src.getServerNames() != null) {
            copy.setServerNames(new ArrayList<>(src.getServerNames()));
        }
        copy.setUseCipherSuitesOrder(src.getUseCipherSuitesOrder());
        return copy;
    }

    private static ThreadFactory daemonThreadFactory(final String prefix) {
        final java.util.concurrent.atomic.AtomicInteger seq = new java.util.concurrent.atomic.AtomicInteger(1);
        return r -> {
            Thread t = new Thread(r, prefix + "-" + seq.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
    }

    private static InternalHttpTransport createHttpTransport(InternalHttpTransport.Config config) {
        try {
            Class<?> impl = Class.forName("io.github.estacyl.http.InternalApacheTransport");
            Constructor<?> ctor = impl.getDeclaredConstructor(InternalHttpTransport.Config.class);
            ctor.setAccessible(true);
            return (InternalHttpTransport) ctor.newInstance(config);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize HTTP transport", e);
        }
    }

    private static InternalWebSocketTransport createWebSocketTransport() {
        try {
            Class<?> impl = Class.forName("io.github.estacyl.http.InternalNvWebSocketTransport");
            Constructor<?> ctor = impl.getDeclaredConstructor();
            ctor.setAccessible(true);
            return (InternalWebSocketTransport) ctor.newInstance();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize WebSocket transport", e);
        }
    }

    /** Builder for {@link HttpClient}. */
    public static final class Builder {
        /** A {@link ProxySelector} that always returns {@link Proxy#NO_PROXY}. */
        public static final ProxySelector NO_PROXY = new ProxySelector() {
            private final List<Proxy> direct = Collections.singletonList(Proxy.NO_PROXY);

            @Override
            public List<Proxy> select(URI uri) {
                return direct;
            }

            @Override
            public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
            }
        };

        private Version version = Version.HTTP_2;
        private Redirect followRedirects = Redirect.NEVER;
        private Duration connectTimeout = Duration.ofSeconds(8);
        private Duration readTimeout = Duration.ofSeconds(12);
        private long maxResponseBytes = 1024L * 1024L;
        private int maxConnections = 16;
        private int maxConnectionsPerRoute = 0;
        private int asyncThreads = 4;
        private int priority = 16;
        private boolean allowPlainHttp;
        private boolean cookies;
        private CookieHandler cookieHandler;
        private Executor executor;
        private SSLContext sslContext;
        private SSLParameters sslParameters;
        private ProxySelector proxySelector;
        private Authenticator authenticator;
        private InetAddress localAddress;
        private RetryPolicy retries = RetryPolicy.none();
        private final List<HttpInterceptor> interceptors = new ArrayList<>();

        public Builder version(Version v) {
            this.version = Objects.requireNonNull(v, "version");
            return this;
        }

        public Builder followRedirects(Redirect policy) {
            this.followRedirects = Objects.requireNonNull(policy, "policy");
            return this;
        }

        public Builder cookieHandler(CookieHandler handler) {
            this.cookieHandler = Objects.requireNonNull(handler, "cookieHandler");
            return this;
        }

        public Builder connectTimeout(Duration v) {
            this.connectTimeout = HttpRequest.positive(v);
            return this;
        }

        public Builder readTimeout(Duration v) {
            this.readTimeout = HttpRequest.positive(v);
            return this;
        }

        public Builder maxResponseBytes(int v) {
            this.maxResponseBytes = positive(v);
            return this;
        }

        public Builder maxResponseBytes(long v) {
            if (v <= 0) {
                throw new IllegalArgumentException("Expected positive value");
            }
            this.maxResponseBytes = v;
            return this;
        }

        public Builder maxConnections(int v) {
            this.maxConnections = positive(v);
            return this;
        }

        public Builder maxConnectionsPerRoute(int v) {
            this.maxConnectionsPerRoute = positive(v);
            return this;
        }

        public Builder asyncThreads(int v) {
            this.asyncThreads = positive(v);
            return this;
        }

        public Builder priority(int priority) {
            if (priority < 1 || priority > 256) {
                throw new IllegalArgumentException("Priority must be between 1 and 256");
            }
            this.priority = priority;
            return this;
        }

        public Builder allowPlainHttp(boolean v) {
            this.allowPlainHttp = v;
            return this;
        }

        public Builder enableCookies(boolean v) {
            this.cookies = v;
            return this;
        }

        public Builder retryPolicy(RetryPolicy v) {
            this.retries = Objects.requireNonNull(v, "retryPolicy");
            return this;
        }

        public Builder interceptor(HttpInterceptor v) {
            this.interceptors.add(Objects.requireNonNull(v, "interceptor"));
            return this;
        }

        public Builder executor(Executor v) {
            this.executor = Objects.requireNonNull(v, "executor");
            return this;
        }

        public Builder sslContext(SSLContext v) {
            this.sslContext = Objects.requireNonNull(v, "sslContext");
            return this;
        }

        public Builder sslParameters(SSLParameters v) {
            this.sslParameters = copySslParameters(Objects.requireNonNull(v, "sslParameters"));
            return this;
        }

        public Builder proxy(ProxySelector selector) {
            this.proxySelector = Objects.requireNonNull(selector, "proxySelector");
            return this;
        }

        /** Fixed HTTP proxy overload preserved for 0.3.0 compatibility. */
        public Builder proxy(InetSocketAddress v) {
            Objects.requireNonNull(v, "proxy");
            if (v.getPort() <= 0 || v.getPort() > 65535) {
                throw new IllegalArgumentException("Invalid proxy port");
            }
            final List<Proxy> fixed = Collections.singletonList(new Proxy(Proxy.Type.HTTP, v));
            this.proxySelector = new ProxySelector() {
                @Override
                public List<Proxy> select(URI uri) {
                    return fixed;
                }

                @Override
                public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
                }
            };
            return this;
        }

        public Builder authenticator(Authenticator a) {
            this.authenticator = Objects.requireNonNull(a, "authenticator");
            return this;
        }

        public Builder localAddress(InetAddress localAddr) {
            this.localAddress = Objects.requireNonNull(localAddr, "localAddr");
            return this;
        }

        public HttpClient build() {
            return new HttpClient(this);
        }

        private static int positive(int n) {
            if (n <= 0) {
                throw new IllegalArgumentException("Expected positive value");
            }
            return n;
        }
    }
}
