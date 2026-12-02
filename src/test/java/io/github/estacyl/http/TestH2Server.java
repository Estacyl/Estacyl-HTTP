package io.github.estacyl.http;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.EntityDetails;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.Message;
import org.apache.hc.core5.http.ProtocolVersion;
import org.apache.hc.core5.http.URIScheme;
import org.apache.hc.core5.http.impl.bootstrap.HttpAsyncServer;
import org.apache.hc.core5.http.message.BasicHttpResponse;
import org.apache.hc.core5.http.nio.AsyncRequestConsumer;
import org.apache.hc.core5.http.nio.AsyncServerRequestHandler;
import org.apache.hc.core5.http.nio.entity.BasicAsyncEntityConsumer;
import org.apache.hc.core5.http.nio.entity.BasicAsyncEntityProducer;
import org.apache.hc.core5.http.nio.ssl.BasicServerTlsStrategy;
import org.apache.hc.core5.http.nio.ssl.TlsStrategy;
import org.apache.hc.core5.http.nio.support.BasicRequestConsumer;
import org.apache.hc.core5.http.nio.support.BasicResponseProducer;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.http2.impl.nio.bootstrap.H2ServerBootstrap;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.reactor.IOSession;
import org.apache.hc.core5.reactor.IOSessionListener;
import org.apache.hc.core5.reactor.ListenerEndpoint;
import org.apache.hc.core5.reactor.ssl.TlsDetails;
import org.apache.hc.core5.util.Timeout;

/**
 * Local controlled TLS HTTP/2 and HTTP/1.1 test server built on Apache HttpCore 5 H2ServerBootstrap.
 * Supports real ALPN negotiation, HTTP/1.1-only fallback testing, and TCP connection counting for multiplexing tests.
 */
final class TestH2Server implements Closeable {
    private static final Method SET_APP_PROTOCOLS = findMethod(SSLParameters.class, "setApplicationProtocols", String[].class);
    private static final Method GET_APP_PROTOCOL = findMethod(SSLEngine.class, "getApplicationProtocol");

    private final HttpAsyncServer server;
    private final ScheduledExecutorService delayExecutor = Executors.newScheduledThreadPool(2);
    private final AtomicInteger acceptedConnections = new AtomicInteger();
    private final AtomicInteger concurrentInFlight = new AtomicInteger();
    private final AtomicInteger maxObservedConcurrency = new AtomicInteger();
    private final URI baseUri;
    private final CountDownLatch slowStarted = new CountDownLatch(1);
    private final CountDownLatch slowRelease = new CountDownLatch(1);

    TestH2Server(SSLContext sslContext, HttpVersionPolicy serverPolicy) throws Exception {
        final String[] alpnProtocols = serverPolicy == HttpVersionPolicy.FORCE_HTTP_1
                ? new String[]{"http/1.1"}
                : new String[]{"h2", "http/1.1"};

        TlsStrategy serverTls = new BasicServerTlsStrategy(
                sslContext,
                (endpoint, engine) -> {
                    SSLParameters params = engine.getSSLParameters();
                    if (SET_APP_PROTOCOLS != null) {
                        try {
                            SET_APP_PROTOCOLS.invoke(params, (Object) alpnProtocols);
                        } catch (Exception ignored) {
                        }
                    }
                    engine.setSSLParameters(params);
                },
                (endpoint, engine) -> {
                    String proto = null;
                    if (GET_APP_PROTOCOL != null) {
                        try {
                            Object val = GET_APP_PROTOCOL.invoke(engine);
                            if (val instanceof String && !((String) val).isEmpty()) {
                                proto = (String) val;
                            }
                        } catch (Exception ignored) {
                        }
                    }
                    return new TlsDetails(engine.getSession(), proto);
                });

        H2ServerBootstrap bootstrap = H2ServerBootstrap.bootstrap()
                .setCanonicalHostName("127.0.0.1")
                .setIOReactorConfig(IOReactorConfig.custom()
                        .setIoThreadCount(2)
                        .setSoTimeout(Timeout.ofSeconds(15))
                        .setTcpNoDelay(true)
                        .build())
                .setVersionPolicy(serverPolicy)
                .setTlsStrategy(serverTls)
                .setIOSessionListener(new IOSessionListener() {
                    @Override public void connected(IOSession session) { acceptedConnections.incrementAndGet(); }
                    @Override public void startTls(IOSession session) {}
                    @Override public void inputReady(IOSession session) {}
                    @Override public void outputReady(IOSession session) {}
                    @Override public void timeout(IOSession session) {}
                    @Override public void exception(IOSession session, Exception ex) {}
                    @Override public void disconnected(IOSession session) {}
                });

        registerBoth(bootstrap, "/echo", byteHandler((req, body, trigger, ctx) -> {
            ProtocolVersion pv = ctx.getProtocolVersion();
            String proto = pv != null ? pv.format() : "unknown";
            BasicHttpResponse resp = new BasicHttpResponse(200);
            resp.addHeader("X-Protocol", proto);
            resp.addHeader("X-Method", req.getMethod());
            String payload = req.getMethod() + ":" + new String(body, StandardCharsets.UTF_8);
            if ("HEAD".equalsIgnoreCase(req.getMethod())) {
                trigger.submitResponse(new BasicResponseProducer(resp), ctx);
            } else {
                trigger.submitResponse(new BasicResponseProducer(resp,
                        new BasicAsyncEntityProducer(payload.getBytes(StandardCharsets.UTF_8), ContentType.TEXT_PLAIN)), ctx);
            }
        }));

        registerBoth(bootstrap, "/multiplex", byteHandler((req, body, trigger, ctx) -> {
            int active = concurrentInFlight.incrementAndGet();
            maxObservedConcurrency.accumulateAndGet(active, Math::max);
            ProtocolVersion pv = ctx.getProtocolVersion();
            String proto = pv != null ? pv.format() : "unknown";
            delayExecutor.schedule(() -> {
                try {
                    BasicHttpResponse resp = new BasicHttpResponse(200);
                    resp.addHeader("X-Protocol", proto);
                    String id = req.getFirstHeader("X-Req-Id") != null ? req.getFirstHeader("X-Req-Id").getValue() : "";
                    trigger.submitResponse(new BasicResponseProducer(resp,
                            new BasicAsyncEntityProducer(("ok:" + id).getBytes(StandardCharsets.UTF_8), ContentType.TEXT_PLAIN)), ctx);
                } catch (Exception ignored) {
                } finally {
                    concurrentInFlight.decrementAndGet();
                }
            }, 120, TimeUnit.MILLISECONDS);
        }));

        registerBoth(bootstrap, "/slow", byteHandler((req, body, trigger, ctx) -> {
            slowStarted.countDown();
            delayExecutor.submit(() -> {
                try {
                    slowRelease.await(10, TimeUnit.SECONDS);
                    BasicHttpResponse resp = new BasicHttpResponse(200);
                    trigger.submitResponse(new BasicResponseProducer(resp,
                            new BasicAsyncEntityProducer("slow-done".getBytes(StandardCharsets.UTF_8), ContentType.TEXT_PLAIN)), ctx);
                } catch (Exception ignored) {
                }
            });
        }));

        registerBoth(bootstrap, "/large", byteHandler((req, body, trigger, ctx) -> {
            int size = 256 * 1024;
            Header sz = req.getFirstHeader("X-Size");
            if (sz != null) {
                size = Integer.parseInt(sz.getValue());
            }
            byte[] data = new byte[size];
            for (int i = 0; i < size; i++) {
                data[i] = (byte) ('A' + (i % 26));
            }
            BasicHttpResponse resp = new BasicHttpResponse(200);
            trigger.submitResponse(new BasicResponseProducer(resp,
                    new BasicAsyncEntityProducer(data, ContentType.APPLICATION_OCTET_STREAM)), ctx);
        }));

        registerBoth(bootstrap, "/downgrade", byteHandler((req, body, trigger, ctx) -> {
            Header target = req.getFirstHeader("X-Target");
            BasicHttpResponse resp = new BasicHttpResponse(302);
            resp.addHeader("Location", target != null ? target.getValue() : "http://127.0.0.1:80/");
            trigger.submitResponse(new BasicResponseProducer(resp), ctx);
        }));

        this.server = bootstrap.create();
        this.server.start();
        Future<ListenerEndpoint> epFuture = server.listen(new InetSocketAddress("127.0.0.1", 0), URIScheme.HTTPS);
        ListenerEndpoint endpoint = epFuture.get(5, TimeUnit.SECONDS);
        InetSocketAddress addr = (InetSocketAddress) endpoint.getAddress();
        this.baseUri = URI.create("https://127.0.0.1:" + addr.getPort());
    }

    URI baseUri() {
        return baseUri;
    }

    URI localhostUri() {
        return URI.create("https://localhost:" + baseUri.getPort());
    }

    int acceptedConnections() {
        return acceptedConnections.get();
    }

    int maxObservedConcurrency() {
        return maxObservedConcurrency.get();
    }

    void resetCounters() {
        acceptedConnections.set(0);
        maxObservedConcurrency.set(0);
    }

    boolean awaitSlowStarted(long timeout, TimeUnit unit) throws InterruptedException {
        return slowStarted.await(timeout, unit);
    }

    void releaseSlow() {
        slowRelease.countDown();
    }

    @Override
    public void close() {
        slowRelease.countDown();
        delayExecutor.shutdownNow();
        server.close(CloseMode.IMMEDIATE);
    }

    private static <T> void registerBoth(H2ServerBootstrap bootstrap, String path, AsyncServerRequestHandler<T> handler) {
        bootstrap.register(path, handler);
        bootstrap.registerVirtual("localhost", path, handler);
    }

    private interface ExchangeLogic {
        void handle(org.apache.hc.core5.http.HttpRequest req,
                    byte[] body,
                    AsyncServerRequestHandler.ResponseTrigger trigger,
                    HttpContext ctx) throws HttpException, IOException;
    }

    private static AsyncServerRequestHandler<Message<org.apache.hc.core5.http.HttpRequest, byte[]>> byteHandler(ExchangeLogic logic) {
        return new AsyncServerRequestHandler<Message<org.apache.hc.core5.http.HttpRequest, byte[]>>() {
            @Override
            public AsyncRequestConsumer<Message<org.apache.hc.core5.http.HttpRequest, byte[]>> prepare(
                    org.apache.hc.core5.http.HttpRequest request,
                    EntityDetails entityDetails,
                    HttpContext context) {
                return new BasicRequestConsumer<>(entityDetails != null ? new BasicAsyncEntityConsumer() : null);
            }

            @Override
            public void handle(Message<org.apache.hc.core5.http.HttpRequest, byte[]> requestObject,
                               ResponseTrigger responseTrigger,
                               HttpContext context) throws HttpException, IOException {
                byte[] body = requestObject.getBody() != null ? requestObject.getBody() : new byte[0];
                logic.handle(requestObject.getHead(), body, responseTrigger, context);
            }
        };
    }

    private static Method findMethod(Class<?> clazz, String name, Class<?>... params) {
        try {
            return clazz.getMethod(name, params);
        } catch (Throwable ignored) {
            return null;
        }
    }
}
