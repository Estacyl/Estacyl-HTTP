package io.github.estacyl.http;

import com.neovisionaries.ws.client.HostnameUnverifiedException;
import com.neovisionaries.ws.client.OpeningHandshakeException;
import com.neovisionaries.ws.client.ProxySettings;
import com.neovisionaries.ws.client.StatusLine;
import com.neovisionaries.ws.client.ThreadType;
import com.neovisionaries.ws.client.WebSocketAdapter;
import com.neovisionaries.ws.client.WebSocketError;
import com.neovisionaries.ws.client.WebSocketException;
import com.neovisionaries.ws.client.WebSocketFactory;
import com.neovisionaries.ws.client.WebSocketFrame;
import java.io.IOException;
import java.net.CookieHandler;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.apache.hc.core5.http.ssl.TLS;
import org.apache.hc.core5.http.ssl.TlsCiphers;

/**
 * Private WebSocket transport adapter built on {@code com.neovisionaries:nv-websocket-client},
 * implementing Java 21 {@link WebSocket} semantics including receive-side demand backpressure,
 * fragmented frames, RFC 6455 close validation, strict TLS hostname verification, cookies, and proxies.
 */
final class InternalNvWebSocketTransport implements InternalWebSocketTransport {
    private static final int MAX_CONTROL_PAYLOAD = 125;
    private static final int MAX_CLOSE_REASON_BYTES = 123;

    InternalNvWebSocketTransport() {
    }

    @Override
    public CompletableFuture<WebSocket> connect(
            final URI uri,
            final Map<String, List<String>> headers,
            final List<String> subprotocols,
            final Duration connectTimeout,
            final SSLContext sslContext,
            final SSLParameters sslParameters,
            final ProxySelector proxySelector,
            final CookieHandler cookieHandler,
            final Executor callbackExecutor,
            final WebSocket.Listener listener,
            final Runnable onClosed) {

        final CompletableFuture<WebSocket> connectFuture = new CompletableFuture<>();
        final Runnable connectTask = () -> {
            if (connectFuture.isCancelled()) {
                return;
            }
            com.neovisionaries.ws.client.WebSocket raw = null;
            try {
                WebSocketFactory factory = new WebSocketFactory();
                int timeoutMs = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, connectTimeout.toMillis()));
                factory.setConnectionTimeout(timeoutMs);
                factory.setSocketTimeout(timeoutMs);
                factory.setVerifyHostname(true);
                factory.setSSLSocketFactory(new ConfiguringSSLSocketFactory(
                        sslContext.getSocketFactory(), sslParameters));

                configureProxy(factory, proxySelector, uri);

                raw = factory.createSocket(uri, timeoutMs);
                raw.setMissingCloseFrameAllowed(false);

                Map<String, List<String>> outboundHeaders = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                for (Map.Entry<String, List<String>> e : headers.entrySet()) {
                    outboundHeaders.put(e.getKey(), new ArrayList<>(e.getValue()));
                }
                if (cookieHandler != null) {
                    URI httpUri = toHttpUri(uri);
                    Map<String, List<String>> cookieHeaders = cookieHandler.get(httpUri, outboundHeaders);
                    if (cookieHeaders != null) {
                        for (Map.Entry<String, List<String>> e : cookieHeaders.entrySet()) {
                            if (e.getKey() != null && e.getValue() != null
                                    && ("Cookie".equalsIgnoreCase(e.getKey()) || "Cookie2".equalsIgnoreCase(e.getKey()))) {
                                List<String> vals = outboundHeaders.computeIfAbsent(e.getKey(), k -> new ArrayList<>());
                                for (String v : e.getValue()) {
                                    if (v != null && !v.isEmpty()) {
                                        HttpHeaders.validateTokenAndValue(e.getKey(), v);
                                        vals.add(v);
                                    }
                                }
                            }
                        }
                    }
                }
                for (Map.Entry<String, List<String>> e : outboundHeaders.entrySet()) {
                    for (String v : e.getValue()) {
                        raw.addHeader(e.getKey(), v);
                    }
                }
                for (String proto : subprotocols) {
                    raw.addProtocol(proto);
                }

                NvWebSocketImpl impl = new NvWebSocketImpl(
                        raw, uri, cookieHandler, listener, onClosed);
                raw.addListener(impl.adapter());

                raw.connect();

                if (connectFuture.isCancelled()) {
                    impl.abort();
                    return;
                }

                // Invoke onOpen before completing buildAsync and before releasing frame delivery.
                impl.deliverOpen();

                if (!connectFuture.complete(impl)) {
                    impl.abort();
                }
            } catch (Throwable t) {
                if (raw != null) {
                    try {
                        raw.disconnect();
                    } catch (RuntimeException ignored) {
                    }
                }
                connectFuture.completeExceptionally(mapConnectException(uri, t));
                if (onClosed != null) {
                    onClosed.run();
                }
            }
        };

        try {
            callbackExecutor.execute(connectTask);
        } catch (RejectedExecutionException e) {
            connectFuture.completeExceptionally(new IOException("HTTP client executor rejected WebSocket connect", e));
        }
        return connectFuture;
    }

    private static void configureProxy(WebSocketFactory factory, ProxySelector selector, URI wsUri) {
        if (selector == null) {
            return;
        }
        List<Proxy> proxies = selector.select(toHttpUri(wsUri));
        if (proxies == null) {
            return;
        }
        for (Proxy proxy : proxies) {
            if (proxy == null || proxy.type() == Proxy.Type.DIRECT) {
                return;
            }
            if (proxy.type() == Proxy.Type.HTTP && proxy.address() instanceof InetSocketAddress) {
                InetSocketAddress addr = (InetSocketAddress) proxy.address();
                ProxySettings settings = factory.getProxySettings();
                settings.setHost(addr.getHostString());
                settings.setPort(addr.getPort());
                return;
            }
        }
    }

    private static URI toHttpUri(URI wsUri) {
        String scheme = "wss".equalsIgnoreCase(wsUri.getScheme()) ? "https" : "http";
        try {
            return new URI(scheme, wsUri.getRawUserInfo(), wsUri.getHost(), wsUri.getPort(),
                    wsUri.getRawPath(), wsUri.getRawQuery(), null);
        } catch (URISyntaxException e) {
            return wsUri;
        }
    }

    private static Throwable mapConnectException(URI uri, Throwable t) {
        if (t instanceof OpeningHandshakeException) {
            OpeningHandshakeException ohe = (OpeningHandshakeException) t;
            StatusLine sl = ohe.getStatusLine();
            int code = sl != null ? sl.getStatusCode() : 0;
            Map<String, List<String>> hdrs = ohe.getHeaders() != null ? ohe.getHeaders() : Collections.emptyMap();
            byte[] body = ohe.getBody() != null ? ohe.getBody() : new byte[0];
            HttpResponse<byte[]> resp = new HttpResponse<>(
                    code, null, toHttpUri(uri), HttpHeaders.copy(hdrs), body,
                    HttpClient.Version.HTTP_1_1, null, null);
            return new WebSocketHandshakeException(resp, ohe);
        }
        if (t instanceof HostnameUnverifiedException) {
            SSLPeerUnverifiedException ex = new SSLPeerUnverifiedException(t.getMessage());
            ex.initCause(t);
            return ex;
        }
        if (t instanceof WebSocketException) {
            WebSocketException wse = (WebSocketException) t;
            Throwable cause = wse.getCause();
            Throwable cur = wse;
            while (cur != null) {
                if (cur instanceof SocketTimeoutException) {
                    return new HttpConnectTimeoutException("WebSocket connect timed out", cur);
                }
                if (cur instanceof SSLException) {
                    return cur;
                }
                cur = cur.getCause();
            }
            if (wse.getError() == WebSocketError.SSL_HANDSHAKE_ERROR) {
                return new SSLException(wse.getMessage(), cause != null ? cause : wse);
            }
            if (wse.getError() == WebSocketError.HOSTNAME_UNVERIFIED) {
                SSLPeerUnverifiedException ex = new SSLPeerUnverifiedException(wse.getMessage());
                ex.initCause(wse);
                return ex;
            }
            if (cause instanceof IOException) {
                return cause;
            }
            return new IOException(wse.getMessage(), wse);
        }
        if (t instanceof SocketTimeoutException) {
            return new HttpConnectTimeoutException("WebSocket connect timed out", t);
        }
        if (t instanceof IOException) {
            return t;
        }
        return new IOException(t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName(), t);
    }

    /** SSLSocketFactory wrapper applying user SSLParameters while strictly enforcing HTTPS hostname verification. */
    private static final class ConfiguringSSLSocketFactory extends SSLSocketFactory {
        private final SSLSocketFactory delegate;
        private final SSLParameters userParameters;

        ConfiguringSSLSocketFactory(SSLSocketFactory delegate, SSLParameters userParameters) {
            this.delegate = delegate;
            this.userParameters = userParameters != null ? HttpClient.copySslParameters(userParameters) : null;
        }

        private Socket configure(Socket socket) {
            if (socket instanceof SSLSocket) {
                SSLSocket sslSocket = (SSLSocket) socket;
                SSLParameters params = sslSocket.getSSLParameters();
                String[] configuredProtocols = userParameters != null ? userParameters.getProtocols() : null;
                if (configuredProtocols != null && configuredProtocols.length > 0) {
                    params.setProtocols(configuredProtocols.clone());
                } else {
                    params.setProtocols(TLS.excludeWeak(sslSocket.getEnabledProtocols()));
                }
                String[] configuredCiphers = userParameters != null ? userParameters.getCipherSuites() : null;
                if (configuredCiphers != null && configuredCiphers.length > 0) {
                    params.setCipherSuites(configuredCiphers.clone());
                } else {
                    params.setCipherSuites(TlsCiphers.excludeWeak(sslSocket.getEnabledCipherSuites()));
                }
                if (userParameters != null) {
                    if (userParameters.getAlgorithmConstraints() != null) {
                        params.setAlgorithmConstraints(userParameters.getAlgorithmConstraints());
                    }
                    if (userParameters.getServerNames() != null) {
                        params.setServerNames(userParameters.getServerNames());
                    }
                    if (userParameters.getSNIMatchers() != null) {
                        params.setSNIMatchers(userParameters.getSNIMatchers());
                    }
                    if (userParameters.getUseCipherSuitesOrder()) {
                        params.setUseCipherSuitesOrder(true);
                    }
                }
                // Always enforce HTTPS hostname verification.
                params.setEndpointIdentificationAlgorithm("HTTPS");
                sslSocket.setSSLParameters(params);
            }
            return socket;
        }

        @Override public String[] getDefaultCipherSuites() { return delegate.getDefaultCipherSuites(); }
        @Override public String[] getSupportedCipherSuites() { return delegate.getSupportedCipherSuites(); }
        @Override public Socket createSocket() throws IOException { return configure(delegate.createSocket()); }
        @Override public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws IOException {
            return configure(delegate.createSocket(s, host, port, autoClose));
        }
        @Override public Socket createSocket(String host, int port) throws IOException {
            return configure(delegate.createSocket(host, port));
        }
        @Override public Socket createSocket(String host, int port, InetAddress localHost, int localPort) throws IOException {
            return configure(delegate.createSocket(host, port, localHost, localPort));
        }
        @Override public Socket createSocket(InetAddress host, int port) throws IOException {
            return configure(delegate.createSocket(host, port));
        }
        @Override public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) throws IOException {
            return configure(delegate.createSocket(address, port, localAddress, localPort));
        }
    }

    /** Java 21-compatible WebSocket facade wrapping nv-websocket-client with demand backpressure and safe lifecycle. */
    private static final class NvWebSocketImpl implements WebSocket {
        private enum FragmentState { NONE, TEXT, BINARY }

        private final com.neovisionaries.ws.client.WebSocket raw;
        private final URI uri;
        private final CookieHandler cookieHandler;
        private final Listener listener;
        private final Runnable onClosed;

        private final Object sendLock = new Object();
        private final Map<WebSocketFrame, CompletableFuture<WebSocket>> pendingSends = new IdentityHashMap<>();
        private FragmentState outboundFragment = FragmentState.NONE;
        private volatile boolean outputClosed;
        private volatile boolean inputClosed;
        private final AtomicBoolean aborted = new AtomicBoolean();
        private final AtomicBoolean closedCallbackRun = new AtomicBoolean();
        private final AtomicBoolean closeDelivered = new AtomicBoolean();

        private final ReentrantLock demandLock = new ReentrantLock();
        private final Condition demandCondition = demandLock.newCondition();
        private boolean openCompleted;
        private long demand;
        private volatile Thread activeReaderThread;

        private FragmentState inboundFragment = FragmentState.NONE;
        private final CharsetDecoder utf8Decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        private ByteBuffer utf8Leftover = ByteBuffer.allocate(0);

        NvWebSocketImpl(com.neovisionaries.ws.client.WebSocket raw,
                        URI uri,
                        CookieHandler cookieHandler,
                        Listener listener,
                        Runnable onClosed) {
            this.raw = raw;
            this.uri = uri;
            this.cookieHandler = cookieHandler;
            this.listener = listener;
            this.onClosed = onClosed;
        }

        void deliverOpen() {
            try {
                listener.onOpen(this);
            } catch (Throwable t) {
                invokeOnError(t);
            } finally {
                demandLock.lock();
                try {
                    openCompleted = true;
                    demandCondition.signalAll();
                } finally {
                    demandLock.unlock();
                }
            }
        }

        @Override
        public CompletableFuture<WebSocket> sendText(CharSequence data, boolean last) {
            Objects.requireNonNull(data, "data");
            String text = data.toString();
            synchronized (sendLock) {
                if (outputClosed || aborted.get()) {
                    return failed(new IOException("WebSocket output is closed"));
                }
                if (outboundFragment == FragmentState.BINARY) {
                    return failed(new IllegalStateException("Cannot send text while binary message fragment is in progress"));
                }
                WebSocketFrame frame;
                if (outboundFragment == FragmentState.TEXT) {
                    frame = WebSocketFrame.createContinuationFrame(text).setFin(last);
                } else {
                    frame = WebSocketFrame.createTextFrame(text).setFin(last);
                }
                outboundFragment = last ? FragmentState.NONE : FragmentState.TEXT;
                return enqueueFrame(frame);
            }
        }

        @Override
        public CompletableFuture<WebSocket> sendBinary(ByteBuffer data, boolean last) {
            Objects.requireNonNull(data, "data");
            byte[] payload = drainBuffer(data);
            synchronized (sendLock) {
                if (outputClosed || aborted.get()) {
                    return failed(new IOException("WebSocket output is closed"));
                }
                if (outboundFragment == FragmentState.TEXT) {
                    return failed(new IllegalStateException("Cannot send binary while text message fragment is in progress"));
                }
                WebSocketFrame frame;
                if (outboundFragment == FragmentState.BINARY) {
                    frame = WebSocketFrame.createContinuationFrame(payload).setFin(last);
                } else {
                    frame = WebSocketFrame.createBinaryFrame(payload).setFin(last);
                }
                outboundFragment = last ? FragmentState.NONE : FragmentState.BINARY;
                return enqueueFrame(frame);
            }
        }

        @Override
        public CompletableFuture<WebSocket> sendPing(ByteBuffer message) {
            Objects.requireNonNull(message, "message");
            if (message.remaining() > MAX_CONTROL_PAYLOAD) {
                return failed(new IllegalArgumentException("Ping payload exceeds 125 bytes"));
            }
            byte[] payload = drainBuffer(message);
            synchronized (sendLock) {
                if (outputClosed || aborted.get()) {
                    return failed(new IOException("WebSocket output is closed"));
                }
                return enqueueFrame(WebSocketFrame.createPingFrame(payload));
            }
        }

        @Override
        public CompletableFuture<WebSocket> sendPong(ByteBuffer message) {
            Objects.requireNonNull(message, "message");
            if (message.remaining() > MAX_CONTROL_PAYLOAD) {
                return failed(new IllegalArgumentException("Pong payload exceeds 125 bytes"));
            }
            byte[] payload = drainBuffer(message);
            synchronized (sendLock) {
                if (outputClosed || aborted.get()) {
                    return failed(new IOException("WebSocket output is closed"));
                }
                return enqueueFrame(WebSocketFrame.createPongFrame(payload));
            }
        }

        @Override
        public CompletableFuture<WebSocket> sendClose(int statusCode, String reason) {
            Objects.requireNonNull(reason, "reason");
            if (!isValidOutboundCloseCode(statusCode)) {
                return failed(new IllegalArgumentException("Invalid WebSocket close status code: " + statusCode));
            }
            if (reason.getBytes(StandardCharsets.UTF_8).length > MAX_CLOSE_REASON_BYTES) {
                return failed(new IllegalArgumentException("Close reason exceeds 123 UTF-8 bytes"));
            }
            synchronized (sendLock) {
                if (outputClosed || aborted.get()) {
                    return CompletableFuture.completedFuture(this);
                }
                outputClosed = true;
                outboundFragment = FragmentState.NONE;
                WebSocketFrame frame = WebSocketFrame.createCloseFrame(statusCode, reason);
                return enqueueFrame(frame);
            }
        }

        private CompletableFuture<WebSocket> enqueueFrame(WebSocketFrame frame) {
            CompletableFuture<WebSocket> cf = new CompletableFuture<>();
            pendingSends.put(frame, cf);
            try {
                raw.sendFrame(frame);
            } catch (Throwable t) {
                pendingSends.remove(frame);
                cf.completeExceptionally(t instanceof IOException ? t : new IOException(t));
            }
            return cf;
        }

        @Override
        public void request(long n) {
            if (n <= 0) {
                throw new IllegalArgumentException("Demand must be positive: " + n);
            }
            demandLock.lock();
            try {
                demand = (demand == Long.MAX_VALUE || n > Long.MAX_VALUE - demand)
                        ? Long.MAX_VALUE : demand + n;
                demandCondition.signalAll();
            } finally {
                demandLock.unlock();
            }
        }

        @Override
        public String getSubprotocol() {
            String agreed = raw.getAgreedProtocol();
            return agreed == null ? "" : agreed;
        }

        @Override
        public boolean isOutputClosed() {
            return outputClosed;
        }

        @Override
        public boolean isInputClosed() {
            return inputClosed;
        }

        @Override
        public void abort() {
            if (aborted.compareAndSet(false, true)) {
                outputClosed = true;
                inputClosed = true;
                wakeReader();
                failAllPendingSends(new IOException("WebSocket aborted"));
                try {
                    Socket s = raw.getSocket();
                    if (s != null) {
                        s.close();
                    }
                } catch (IOException ignored) {
                }
                try {
                    raw.disconnect();
                } catch (RuntimeException ignored) {
                }
                notifyClosedOnce();
            }
        }

        private void wakeReader() {
            demandLock.lock();
            try {
                openCompleted = true;
                demandCondition.signalAll();
            } finally {
                demandLock.unlock();
            }
            Thread reader = activeReaderThread;
            if (reader != null) {
                reader.interrupt();
            }
        }

        private void notifyClosedOnce() {
            if (closedCallbackRun.compareAndSet(false, true) && onClosed != null) {
                onClosed.run();
            }
        }

        private void failAllPendingSends(IOException ex) {
            List<CompletableFuture<WebSocket>> toFail;
            synchronized (sendLock) {
                toFail = new ArrayList<>(pendingSends.values());
                pendingSends.clear();
            }
            for (CompletableFuture<WebSocket> cf : toFail) {
                cf.completeExceptionally(ex);
            }
        }

        private boolean awaitOpenAndDemand(boolean requireDemand) {
            activeReaderThread = Thread.currentThread();
            demandLock.lock();
            try {
                while (!openCompleted && !aborted.get()) {
                    demandCondition.await();
                }
                if (aborted.get()) {
                    return false;
                }
                if (requireDemand) {
                    while (demand <= 0 && !aborted.get()) {
                        demandCondition.await();
                    }
                    if (aborted.get()) {
                        return false;
                    }
                    if (demand != Long.MAX_VALUE) {
                        demand--;
                    }
                }
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                demandLock.unlock();
            }
        }

        private void awaitStage(CompletionStage<?> stage) {
            if (stage == null || aborted.get()) {
                return;
            }
            CompletableFuture<?> cf = stage.toCompletableFuture();
            if (cf.isDone()) {
                return;
            }
            try {
                cf.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | CancellationException ignored) {
            }
        }

        private void invokeOnError(Throwable t) {
            try {
                listener.onError(this, t);
            } catch (Throwable ignored) {
            }
        }

        private CharSequence decodeTextChunk(byte[] payload, boolean fin) throws CharacterCodingException {
            byte[] data = payload == null ? new byte[0] : payload;
            ByteBuffer src;
            if (utf8Leftover.hasRemaining()) {
                ByteBuffer combined = ByteBuffer.allocate(utf8Leftover.remaining() + data.length);
                combined.put(utf8Leftover);
                combined.put(data);
                combined.flip();
                src = combined;
            } else {
                src = ByteBuffer.wrap(data);
            }
            StringBuilder sb = new StringBuilder(src.remaining());
            CharBuffer out = CharBuffer.allocate(Math.max(32, src.remaining() + 8));
            while (true) {
                CoderResult cr = utf8Decoder.decode(src, out, fin);
                out.flip();
                sb.append(out);
                out.clear();
                if (cr.isError()) {
                    cr.throwException();
                }
                if (!cr.isOverflow()) {
                    break;
                }
            }
            if (fin) {
                while (true) {
                    CoderResult cr = utf8Decoder.flush(out);
                    out.flip();
                    sb.append(out);
                    out.clear();
                    if (cr.isError()) {
                        cr.throwException();
                    }
                    if (!cr.isOverflow()) {
                        break;
                    }
                }
                utf8Decoder.reset();
                utf8Leftover = ByteBuffer.allocate(0);
            } else if (src.hasRemaining()) {
                byte[] rem = new byte[src.remaining()];
                src.get(rem);
                utf8Leftover = ByteBuffer.wrap(rem);
            } else {
                utf8Leftover = ByteBuffer.allocate(0);
            }
            return sb.toString();
        }

        WebSocketAdapter adapter() {
            return new WebSocketAdapter() {
                @Override
                public void onThreadCreated(com.neovisionaries.ws.client.WebSocket ws, ThreadType threadType, Thread thread) {
                    thread.setDaemon(true);
                }

                @Override
                public void onConnected(com.neovisionaries.ws.client.WebSocket ws, Map<String, List<String>> serverHeaders) {
                    // Clear handshake read timeout so idle open WebSocket connections do not time out.
                    try {
                        Socket s = ws.getSocket();
                        if (s != null) {
                            s.setSoTimeout(0);
                        }
                    } catch (IOException ignored) {
                    }
                    if (cookieHandler != null && serverHeaders != null) {
                        try {
                            cookieHandler.put(toHttpUri(uri), serverHeaders);
                        } catch (IOException ignored) {
                        }
                    }
                }

                @Override
                public void onTextFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    if (aborted.get()) {
                        return;
                    }
                    boolean fin = frame.getFin();
                    inboundFragment = fin ? FragmentState.NONE : FragmentState.TEXT;
                    if (!awaitOpenAndDemand(true)) {
                        return;
                    }
                    try {
                        CharSequence text = decodeTextChunk(frame.getPayload(), fin);
                        CompletionStage<?> stage = listener.onText(NvWebSocketImpl.this, text, fin);
                        awaitStage(stage);
                    } catch (Throwable t) {
                        invokeOnError(t);
                    }
                }

                @Override
                public void onBinaryFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    if (aborted.get()) {
                        return;
                    }
                    boolean fin = frame.getFin();
                    inboundFragment = fin ? FragmentState.NONE : FragmentState.BINARY;
                    if (!awaitOpenAndDemand(true)) {
                        return;
                    }
                    byte[] payload = frame.getPayload();
                    ByteBuffer buf = ByteBuffer.wrap(payload == null ? new byte[0] : payload.clone());
                    try {
                        CompletionStage<?> stage = listener.onBinary(NvWebSocketImpl.this, buf, fin);
                        awaitStage(stage);
                    } catch (Throwable t) {
                        invokeOnError(t);
                    }
                }

                @Override
                public void onContinuationFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    if (aborted.get()) {
                        return;
                    }
                    boolean fin = frame.getFin();
                    FragmentState mode = inboundFragment;
                    if (fin) {
                        inboundFragment = FragmentState.NONE;
                    }
                    if (!awaitOpenAndDemand(true)) {
                        return;
                    }
                    try {
                        if (mode == FragmentState.TEXT) {
                            CharSequence text = decodeTextChunk(frame.getPayload(), fin);
                            CompletionStage<?> stage = listener.onText(NvWebSocketImpl.this, text, fin);
                            awaitStage(stage);
                        } else if (mode == FragmentState.BINARY) {
                            byte[] payload = frame.getPayload();
                            ByteBuffer buf = ByteBuffer.wrap(payload == null ? new byte[0] : payload.clone());
                            CompletionStage<?> stage = listener.onBinary(NvWebSocketImpl.this, buf, fin);
                            awaitStage(stage);
                        }
                    } catch (Throwable t) {
                        invokeOnError(t);
                    }
                }

                @Override
                public void onPingFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    if (aborted.get()) {
                        return;
                    }
                    if (!awaitOpenAndDemand(true)) {
                        return;
                    }
                    byte[] payload = frame.getPayload();
                    ByteBuffer buf = ByteBuffer.wrap(payload == null ? new byte[0] : payload.clone());
                    try {
                        CompletionStage<?> stage = listener.onPing(NvWebSocketImpl.this, buf);
                        awaitStage(stage);
                    } catch (Throwable t) {
                        invokeOnError(t);
                    }
                }

                @Override
                public void onPongFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    if (aborted.get()) {
                        return;
                    }
                    if (!awaitOpenAndDemand(true)) {
                        return;
                    }
                    byte[] payload = frame.getPayload();
                    ByteBuffer buf = ByteBuffer.wrap(payload == null ? new byte[0] : payload.clone());
                    try {
                        CompletionStage<?> stage = listener.onPong(NvWebSocketImpl.this, buf);
                        awaitStage(stage);
                    } catch (Throwable t) {
                        invokeOnError(t);
                    }
                }

                @Override
                public void onCloseFrame(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    inputClosed = true;
                    if (aborted.get()) {
                        return;
                    }
                    if (!awaitOpenAndDemand(false)) {
                        return;
                    }
                    if (closeDelivered.compareAndSet(false, true)) {
                        int statusCode = frame.getPayloadLength() >= 2 ? frame.getCloseCode() : 1005;
                        String reason = frame.getCloseReason() != null ? frame.getCloseReason() : "";
                        try {
                            CompletionStage<?> stage = listener.onClose(NvWebSocketImpl.this, statusCode, reason);
                            awaitStage(stage);
                        } catch (Throwable t) {
                            invokeOnError(t);
                        } finally {
                            outputClosed = true;
                        }
                    }
                }

                @Override
                public void onFrameSent(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    CompletableFuture<WebSocket> cf;
                    synchronized (sendLock) {
                        cf = pendingSends.remove(frame);
                    }
                    if (cf != null) {
                        cf.complete(NvWebSocketImpl.this);
                    }
                }

                @Override
                public void onFrameUnsent(com.neovisionaries.ws.client.WebSocket ws, WebSocketFrame frame) {
                    CompletableFuture<WebSocket> cf;
                    synchronized (sendLock) {
                        cf = pendingSends.remove(frame);
                    }
                    if (cf != null) {
                        cf.completeExceptionally(new IOException("WebSocket frame could not be sent"));
                    }
                }

                @Override
                public void onSendError(com.neovisionaries.ws.client.WebSocket ws, WebSocketException cause, WebSocketFrame frame) {
                    CompletableFuture<WebSocket> cf;
                    synchronized (sendLock) {
                        cf = pendingSends.remove(frame);
                    }
                    IOException ioe = new IOException(cause.getMessage(), cause);
                    if (cf != null) {
                        cf.completeExceptionally(ioe);
                    }
                    if (!aborted.get()) {
                        invokeOnError(ioe);
                    }
                }

                @Override
                public void onError(com.neovisionaries.ws.client.WebSocket ws, WebSocketException cause) {
                    if (!aborted.get()) {
                        Throwable err = cause.getCause() instanceof IOException
                                ? cause.getCause() : new IOException(cause.getMessage(), cause);
                        invokeOnError(err);
                    }
                }

                @Override
                public void onDisconnected(com.neovisionaries.ws.client.WebSocket ws,
                                           WebSocketFrame serverCloseFrame,
                                           WebSocketFrame clientCloseFrame,
                                           boolean closedByServer) {
                    inputClosed = true;
                    outputClosed = true;
                    failAllPendingSends(new IOException("WebSocket disconnected"));
                    if (!aborted.get() && serverCloseFrame == null && closeDelivered.compareAndSet(false, true)) {
                        if (awaitOpenAndDemand(false)) {
                            try {
                                listener.onClose(NvWebSocketImpl.this, 1006, "");
                            } catch (Throwable t) {
                                invokeOnError(t);
                            }
                        }
                    }
                    notifyClosedOnce();
                }
            };
        }

        private static byte[] drainBuffer(ByteBuffer buf) {
            byte[] out = new byte[buf.remaining()];
            buf.get(out);
            return out;
        }

        private static boolean isValidOutboundCloseCode(int code) {
            if (code < 1000 || code > 4999) {
                return false;
            }
            return code != 1004 && code != 1005 && code != 1006 && code != 1015;
        }

        private static CompletableFuture<WebSocket> failed(Throwable t) {
            CompletableFuture<WebSocket> cf = new CompletableFuture<>();
            cf.completeExceptionally(t);
            return cf;
        }
    }
}
