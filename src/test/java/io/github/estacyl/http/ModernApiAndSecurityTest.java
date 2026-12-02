package io.github.estacyl.http;

import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Tests modern Java 21 API parity, redirects, credential stripping, CookieHandler, ProxySelector,
 * Authenticator, timeouts, Flow/BodyPublishers/BodyHandlers/BodySubscribers, streaming backpressure,
 * retry safety, concurrency, and resource cleanup.
 */
public class ModernApiAndSecurityTest {
    private HttpServer serverA;
    private HttpServer serverB;
    private ExecutorService serverExecutor;
    private URI uriA;
    private URI uriB;

    private final AtomicReference<String> serverBAuthHeader = new AtomicReference<>();
    private final AtomicReference<String> serverBCookieHeader = new AtomicReference<>();
    private final AtomicReference<String> serverAMethodOnTarget = new AtomicReference<>();
    private final AtomicInteger postRetryCounter = new AtomicInteger();
    private final AtomicInteger retryAfterCounter = new AtomicInteger();

    @Before
    public void startServers() throws IOException {
        serverExecutor = Executors.newCachedThreadPool();
        serverA = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverB = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverA.setExecutor(serverExecutor);
        serverB.setExecutor(serverExecutor);

        serverA.start();
        serverB.start();
        uriA = URI.create("http://127.0.0.1:" + serverA.getAddress().getPort());
        uriB = URI.create("http://127.0.0.1:" + serverB.getAddress().getPort());

        serverB.createContext("/target", e -> {
            serverBAuthHeader.set(e.getRequestHeaders().getFirst("Authorization"));
            serverBCookieHeader.set(e.getRequestHeaders().getFirst("Cookie"));
            byte[] out = "reached-B".getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });

        serverA.createContext("/echo", e -> {
            byte[] reqBody = readAll(e.getRequestBody());
            serverAMethodOnTarget.set(e.getRequestMethod());
            String auth = e.getRequestHeaders().getFirst("Authorization");
            if (auth != null) {
                e.getResponseHeaders().add("X-Saw-Auth", auth);
            }
            byte[] resp = (e.getRequestMethod() + ":" + new String(reqBody, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, resp.length);
            e.getResponseBody().write(resp);
            e.close();
        });

        serverA.createContext("/redir-same", e -> {
            e.getResponseHeaders().add("Location", "/echo");
            e.getResponseHeaders().add("Set-Cookie", "hop=1; Path=/");
            e.sendResponseHeaders(302, -1);
            e.close();
        });

        serverA.createContext("/redir-307", e -> {
            readAll(e.getRequestBody());
            e.getResponseHeaders().add("Location", "/echo");
            e.sendResponseHeaders(307, -1);
            e.close();
        });

        serverA.createContext("/redir-cross", e -> {
            e.getResponseHeaders().add("Location", uriB.resolve("/target").toString());
            e.sendResponseHeaders(302, -1);
            e.close();
        });

        serverA.createContext("/redir-loop", e -> {
            e.getResponseHeaders().add("Location", "/redir-loop");
            e.sendResponseHeaders(302, -1);
            e.close();
        });

        serverA.createContext("/cookie-check", e -> {
            String c = e.getRequestHeaders().getFirst("Cookie");
            byte[] out = (c == null ? "no-cookie" : c).getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });

        serverA.createContext("/redir-cookie", e -> {
            e.getResponseHeaders().add("Set-Cookie", "redirToken=xyz; Path=/");
            e.getResponseHeaders().add("Location", "/cookie-check");
            e.sendResponseHeaders(302, -1);
            e.close();
        });

        serverA.createContext("/auth", e -> {
            String auth = e.getRequestHeaders().getFirst("Authorization");
            String expected = "Basic " + Base64.getEncoder().encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8));
            if (expected.equals(auth)) {
                byte[] out = "authenticated".getBytes(StandardCharsets.UTF_8);
                e.sendResponseHeaders(200, out.length);
                e.getResponseBody().write(out);
            } else {
                e.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"estacyl\"");
                e.sendResponseHeaders(401, -1);
            }
            e.close();
        });

        serverA.createContext("/lines", e -> {
            byte[] out = "alpha\r\nbeta\ngamma".getBytes(StandardCharsets.UTF_8);
            e.getResponseHeaders().add("Content-Type", "text/plain; charset=UTF-8");
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });

        serverA.createContext("/latin1", e -> {
            byte[] out = "café".getBytes(StandardCharsets.ISO_8859_1);
            e.getResponseHeaders().add("Content-Type", "text/plain; charset=ISO-8859-1");
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });

        serverA.createContext("/download", e -> {
            String disp = e.getRequestHeaders().getFirst("X-Disp");
            if (disp != null) {
                e.getResponseHeaders().add("Content-Disposition", disp);
            }
            byte[] out = "file-content-ok".getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });

        serverA.createContext("/trickle", e -> {
            e.sendResponseHeaders(200, 0);
            try {
                for (int i = 0; i < 40; i++) {
                    e.getResponseBody().write('x');
                    e.getResponseBody().flush();
                    Thread.sleep(60);
                }
            } catch (Exception ignored) {
            } finally {
                e.close();
            }
        });

        serverA.createContext("/big-stream", e -> {
            int chunks = 64;
            byte[] block = new byte[8192];
            Arrays.fill(block, (byte) 'Z');
            e.sendResponseHeaders(200, (long) chunks * block.length);
            try {
                for (int i = 0; i < chunks; i++) {
                    e.getResponseBody().write(block);
                }
            } catch (IOException ignored) {
            } finally {
                e.close();
            }
        });

        serverA.createContext("/retry-post", e -> {
            readAll(e.getRequestBody());
            int n = postRetryCounter.incrementAndGet();
            e.sendResponseHeaders(n == 1 ? 503 : 200, -1);
            e.close();
        });

        serverA.createContext("/retry-after", e -> {
            int n = retryAfterCounter.incrementAndGet();
            e.getResponseHeaders().add("Retry-After", "5");
            e.sendResponseHeaders(n == 1 ? 503 : 200, -1);
            e.close();
        });
    }

    @After
    public void stopServers() {
        if (serverA != null) {
            serverA.stop(0);
        }
        if (serverB != null) {
            serverB.stop(0);
        }
        if (serverExecutor != null) {
            serverExecutor.shutdownNow();
        }
    }

    @Test
    public void redirectsPreserveSameOriginAuthAndStripCrossOriginCredentials() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()) {
            assertEquals(HttpClient.Redirect.NORMAL, client.followRedirects());

            // 1. Same-origin 302 POST -> GET, preserves Authorization, records previousResponse & final URI
            HttpResponse<String> same = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/redir-same"))
                            .header("Authorization", "Bearer top-secret")
                            .POST(HttpRequest.BodyPublishers.ofString("payload"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, same.statusCode());
            assertEquals("GET:", same.body());
            assertEquals(uriA.resolve("/echo"), same.uri());
            assertEquals("Bearer top-secret", same.header("X-Saw-Auth"));
            assertTrue(same.previousResponse().isPresent());
            assertEquals(302, same.previousResponse().get().statusCode());

            // 2. Cross-origin 302 MUST strip Authorization and Cookie!
            serverBAuthHeader.set("initial");
            serverBCookieHeader.set("initial");
            HttpResponse<String> cross = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/redir-cross"))
                            .header("Authorization", "Bearer top-secret")
                            .header("Cookie", "sid=12345")
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, cross.statusCode());
            assertEquals("reached-B", cross.body());
            assertEquals(uriB.resolve("/target"), cross.uri());
            assertNull("Cross-origin redirect leaked Authorization!", serverBAuthHeader.get());
            assertNull("Cross-origin redirect leaked Cookie!", serverBCookieHeader.get());
        }
    }

    @Test
    public void redirect307PreservesRepeatableBodyAndRefusesNonRepeatableBody() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()) {
            // Repeatable string body IS replayed on 307
            HttpResponse<String> repeatable = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/redir-307"))
                            .POST(HttpRequest.BodyPublishers.ofString("keep-me"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, repeatable.statusCode());
            assertEquals("POST:keep-me", repeatable.body());

            // Non-repeatable InputStream body is NOT replayed on 307 (returns 307 directly)
            AtomicInteger opens = new AtomicInteger();
            HttpResponse<String> nonRepeatable = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/redir-307"))
                            .POST(HttpRequest.BodyPublishers.ofInputStream(() -> {
                                opens.incrementAndGet();
                                return new ByteArrayInputStream("once".getBytes(StandardCharsets.UTF_8));
                            }))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(307, nonRepeatable.statusCode());
            assertEquals(1, opens.get());
        }
    }

    @Test
    public void redirectDowngradePolicyAndLoopLimit() throws Exception {
        TestTlsSupport.Bundle tls = TestTlsSupport.localhost();
        try (TestH2Server httpsServer = new TestH2Server(tls.serverContext, HttpVersionPolicy.NEGOTIATE)) {
            // NORMAL refuses https -> http downgrade
            try (HttpClient normal = HttpClient.newBuilder()
                    .allowPlainHttp(true)
                    .sslContext(tls.trustedClientContext)
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .build()) {
                HttpResponse<String> resp = normal.send(
                        HttpRequest.newBuilder(httpsServer.baseUri().resolve("/downgrade"))
                                .header("X-Target", uriA.resolve("/echo").toString())
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(302, resp.statusCode());
            }

            // ALWAYS follows https -> http when allowPlainHttp(true)
            try (HttpClient always = HttpClient.newBuilder()
                    .allowPlainHttp(true)
                    .sslContext(tls.trustedClientContext)
                    .followRedirects(HttpClient.Redirect.ALWAYS)
                    .build()) {
                HttpResponse<String> resp = always.send(
                        HttpRequest.newBuilder(httpsServer.baseUri().resolve("/downgrade"))
                                .header("X-Target", uriA.resolve("/echo").toString())
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, resp.statusCode());
                assertEquals("GET:", resp.body());
            }

            // ALWAYS still respects allowPlainHttp(false)!
            try (HttpClient secureAlways = HttpClient.newBuilder()
                    .allowPlainHttp(false)
                    .sslContext(tls.trustedClientContext)
                    .followRedirects(HttpClient.Redirect.ALWAYS)
                    .build()) {
                try {
                    secureAlways.send(
                            HttpRequest.newBuilder(httpsServer.baseUri().resolve("/downgrade"))
                                    .header("X-Target", uriA.resolve("/echo").toString())
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    fail("Expected IOException when redirect violates allowPlainHttp(false)");
                } catch (IOException expected) {
                    assertTrue(expected.getMessage().contains("Plain HTTP"));
                }
            }
        }

        // Redirect loop must terminate with IOException
        try (HttpClient loopClient = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()) {
            try {
                loopClient.send(HttpRequest.newBuilder(uriA.resolve("/redir-loop")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                fail("Expected too many redirects error");
            } catch (IOException expected) {
                assertTrue(expected.getMessage().contains("redirects"));
            }
        }
    }

    @Test
    public void cookieHandlerAcrossRedirectsAndAuthenticator() throws Exception {
        CookieManager cookieManager = new CookieManager();
        Authenticator authenticator = new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication("alice", "secret".toCharArray());
            }
        };

        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .cookieHandler(cookieManager)
                .authenticator(authenticator)
                .build()) {
            assertSame(cookieManager, client.cookieHandler().get());
            assertSame(authenticator, client.authenticator().get());

            HttpResponse<String> cookieResp = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/redir-cookie")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, cookieResp.statusCode());
            assertTrue("Expected redirect cookie to be forwarded, got: " + cookieResp.body(),
                    cookieResp.body().contains("redirToken=xyz"));

            HttpResponse<String> authResp = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/auth")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, authResp.statusCode());
            assertEquals("authenticated", authResp.body());
            assertTrue(authResp.previousResponse().isPresent());
            assertEquals(401, authResp.previousResponse().get().statusCode());
        }
    }

    @Test
    public void proxySelectorRoutesRequestsThroughHttpProxy() throws Exception {
        AtomicBoolean proxyHit = new AtomicBoolean();
        HttpServer proxyServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        proxyServer.createContext("/", e -> {
            proxyHit.set(true);
            byte[] out = ("proxied:" + e.getRequestURI()).getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });
        proxyServer.setExecutor(serverExecutor);
        proxyServer.start();
        try {
            InetSocketAddress proxyAddr = new InetSocketAddress("127.0.0.1", proxyServer.getAddress().getPort());
            ProxySelector selector = new ProxySelector() {
                @Override
                public List<Proxy> select(URI uri) {
                    return Collections.singletonList(new Proxy(Proxy.Type.HTTP, proxyAddr));
                }

                @Override
                public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
                }
            };
            try (HttpClient client = HttpClient.newBuilder()
                    .allowPlainHttp(true)
                    .proxy(selector)
                    .build()) {
                assertSame(selector, client.proxy().get());
                HttpResponse<String> resp = client.send(
                        HttpRequest.newBuilder(URI.create("http://proxied.example.test/hello")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, resp.statusCode());
                assertTrue(proxyHit.get());
                assertTrue(resp.body().contains("proxied:"));
            }
        } finally {
            proxyServer.stop(0);
        }
    }

    @Test
    public void requestTimeoutThrowsHttpTimeoutExceptionOnTrickle() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .readTimeout(Duration.ofSeconds(5))
                .build()) {
            try {
                client.send(
                        HttpRequest.newBuilder(uriA.resolve("/trickle"))
                                .timeout(Duration.ofMillis(250))
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                fail("Expected HttpTimeoutException");
            } catch (HttpTimeoutException expected) {
                // expected! Even though server sends 1 byte every 60ms, total request deadline fires.
            }
        }
    }

    @Test
    public void tlsHandshakeTimeoutThrowsHttpConnectTimeoutAndSyncInterruptCancels() throws Exception {
        // 1. Silent TLS endpoint never replies to ClientHello -> handshake/connect timeout
        try (ServerSocket silentTls = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
             HttpClient client = HttpClient.newBuilder()
                     .connectTimeout(Duration.ofMillis(200))
                     .readTimeout(Duration.ofSeconds(5))
                     .build()) {
            Thread acceptor = new Thread(() -> {
                try (Socket s = silentTls.accept()) {
                    Thread.sleep(2000);
                } catch (Exception ignored) {
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();

            try {
                client.send(
                        HttpRequest.newBuilder(URI.create("https://127.0.0.1:" + silentTls.getLocalPort() + "/")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                fail("Expected HttpTimeoutException / HttpConnectTimeoutException");
            } catch (HttpTimeoutException expected) {
                // Handshake / connect timeout mapped to HttpTimeoutException hierarchy
            }
        }

        // 2. Interrupting thread blocked in synchronous send() throws InterruptedIOException & preserves interrupt flag
        try (HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build()) {
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            AtomicBoolean interruptFlagPreserved = new AtomicBoolean();
            CountDownLatch started = new CountDownLatch(1);
            Thread caller = new Thread(() -> {
                started.countDown();
                try {
                    client.send(HttpRequest.newBuilder(uriA.resolve("/trickle")).GET().build(),
                            HttpResponse.BodyHandlers.ofString());
                } catch (Throwable t) {
                    thrown.set(t);
                    interruptFlagPreserved.set(Thread.currentThread().isInterrupted());
                }
            });
            caller.start();
            assertTrue(started.await(2, TimeUnit.SECONDS));
            Thread.sleep(100);
            caller.interrupt();
            caller.join(5000);
            assertTrue("Expected InterruptedIOException, got: " + thrown.get(),
                    thrown.get() instanceof InterruptedIOException);
            assertTrue("Expected interrupt flag to remain set", interruptFlagPreserved.get());
        }
    }

    @Test
    public void bodyPublishersHandlersSubscribersAndFlowParity() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .maxResponseBytes(2 * 1024 * 1024)
                .build()) {
            // 1. BodyPublishers: ofByteArray(off,len), ofByteArrays, concat, fromPublisher
            HttpRequest.BodyPublisher sliced = HttpRequest.BodyPublishers.ofByteArray("xxABCyy".getBytes(StandardCharsets.UTF_8), 2, 3);
            HttpRequest.BodyPublisher iter = HttpRequest.BodyPublishers.ofByteArrays(Arrays.asList(
                    "-D".getBytes(StandardCharsets.UTF_8), "E".getBytes(StandardCharsets.UTF_8)));
            HttpRequest.BodyPublisher combined = HttpRequest.BodyPublishers.concat(sliced, iter);
            assertEquals("POST:ABC-DE", client.send(
                    HttpRequest.newBuilder(uriA.resolve("/echo")).POST(combined).build(),
                    HttpResponse.BodyHandlers.ofString()).body());

            Flow.Publisher<ByteBuffer> reactivePub = subscriber -> {
                final List<ByteBuffer> chunks = Arrays.asList(
                        ByteBuffer.wrap("flow-".getBytes(StandardCharsets.UTF_8)),
                        ByteBuffer.wrap("ok".getBytes(StandardCharsets.UTF_8)));
                subscriber.onSubscribe(new Flow.Subscription() {
                    int idx = 0;
                    boolean cancelled;

                    @Override
                    public void request(long n) {
                        while (n-- > 0 && idx < chunks.size() && !cancelled) {
                            subscriber.onNext(chunks.get(idx++));
                        }
                        if (idx == chunks.size() && !cancelled) {
                            cancelled = true;
                            subscriber.onComplete();
                        }
                    }

                    @Override
                    public void cancel() {
                        cancelled = true;
                    }
                });
            };
            assertEquals("POST:flow-ok", client.send(
                    HttpRequest.newBuilder(uriA.resolve("/echo"))
                            .POST(HttpRequest.BodyPublishers.fromPublisher(reactivePub, 7))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()).body());

            // 2. BodyHandlers.ofString() auto-detects Content-Type charset (ISO-8859-1)
            assertEquals("café", client.send(
                    HttpRequest.newBuilder(uriA.resolve("/latin1")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).body());

            // 3. BodyHandlers.ofLines()
            HttpResponse<Stream<String>> linesResp = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.ofLines());
            try (Stream<String> stream = linesResp.body()) {
                assertEquals(Arrays.asList("alpha", "beta", "gamma"), stream.collect(Collectors.toList()));
            }

            // 4. BodyHandlers.ofByteArrayConsumer
            ByteArrayOutputStream collected = new ByteArrayOutputStream();
            AtomicBoolean sawEof = new AtomicBoolean();
            client.send(HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArrayConsumer(opt -> {
                        if (opt.isPresent()) {
                            collected.write(opt.get(), 0, opt.get().length);
                        } else {
                            sawEof.set(true);
                        }
                    }));
            assertTrue(sawEof.get());
            assertEquals("alpha\r\nbeta\ngamma", new String(collected.toByteArray(), StandardCharsets.UTF_8));

            // 5. BodyHandlers.fromLineSubscriber + buffering + replacing + mapping
            List<String> subLines = new ArrayList<>();
            Flow.Subscriber<String> lineSub = new Flow.Subscriber<String>() {
                Flow.Subscription s;
                @Override public void onSubscribe(Flow.Subscription sub) { s = sub; sub.request(1); }
                @Override public void onNext(String item) { subLines.add(item); s.request(1); }
                @Override public void onError(Throwable t) {}
                @Override public void onComplete() {}
            };
            client.send(HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.buffering(HttpResponse.BodyHandlers.fromLineSubscriber(lineSub), 4));
            assertEquals(Arrays.asList("alpha", "beta", "gamma"), subLines);

            assertEquals("CONST", client.send(
                    HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.replacing("CONST")).body());

            Integer mappedLen = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.from(info -> HttpResponse.BodySubscribers.mapping(
                            HttpResponse.BodySubscribers.ofString(StandardCharsets.UTF_8), String::length))).body();
            assertEquals(Integer.valueOf("alpha\r\nbeta\ngamma".length()), mappedLen);

            // 6. BodyHandlers.ofPublisher()
            Flow.Publisher<List<ByteBuffer>> bodyPub = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/lines")).GET().build(),
                    HttpResponse.BodyHandlers.ofPublisher()).body();
            CompletableFuture<String> pubResult = new CompletableFuture<>();
            ByteArrayOutputStream pubOut = new ByteArrayOutputStream();
            bodyPub.subscribe(new Flow.Subscriber<List<ByteBuffer>>() {
                Flow.Subscription s;
                @Override public void onSubscribe(Flow.Subscription sub) { s = sub; s.request(1); }
                @Override public void onNext(List<ByteBuffer> item) {
                    for (ByteBuffer b : item) {
                        byte[] tmp = new byte[b.remaining()];
                        b.get(tmp);
                        pubOut.write(tmp, 0, tmp.length);
                    }
                    s.request(1);
                }
                @Override public void onError(Throwable t) { pubResult.completeExceptionally(t); }
                @Override public void onComplete() { pubResult.complete(new String(pubOut.toByteArray(), StandardCharsets.UTF_8)); }
            });
            assertEquals("alpha\r\nbeta\ngamma", pubResult.get(5, TimeUnit.SECONDS));

            // 7. BodyHandlers.ofFileDownload (valid filename vs path traversal attack!)
            Path dir = Files.createTempDirectory("estacyl-dl-");
            try {
                HttpResponse<Path> okDl = client.send(
                        HttpRequest.newBuilder(uriA.resolve("/download"))
                                .header("X-Disp", "attachment; filename=\"report.txt\"")
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofFileDownload(dir, StandardOpenOption.CREATE, StandardOpenOption.WRITE));
                assertEquals(dir.toAbsolutePath().normalize().resolve("report.txt"), okDl.body());
                assertEquals("file-content-ok", new String(Files.readAllBytes(okDl.body()), StandardCharsets.UTF_8));

                for (String malicious : Arrays.asList(
                        "attachment; filename=\"../../etc/passwd\"",
                        "attachment; filename=\"sub/evil.txt\"",
                        "attachment; filename=\"..\\evil.txt\"",
                        "attachment; filename=\"..\"")) {
                    try {
                        client.send(
                                HttpRequest.newBuilder(uriA.resolve("/download"))
                                        .header("X-Disp", malicious)
                                        .GET()
                                        .build(),
                                HttpResponse.BodyHandlers.ofFileDownload(dir));
                        fail("Expected path traversal rejection for: " + malicious);
                    } catch (IOException expected) {
                        // rejected!
                    }
                }
            } finally {
                Files.deleteIfExists(dir.resolve("report.txt"));
                Files.deleteIfExists(dir);
            }
        }
    }

    @Test
    public void earlyStreamCloseReleasesConnectionAndSlowConsumerWorksSafely() throws Exception {
        // Pool size 1: proves closing InputStream early releases connection cleanly for subsequent requests!
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .maxConnections(1)
                .maxResponseBytes(1024 * 1024)
                .build()) {
            for (int i = 0; i < 3; i++) {
                try (InputStream in = client.send(
                        HttpRequest.newBuilder(uriA.resolve("/big-stream")).GET().build(),
                        HttpResponse.BodyHandlers.ofInputStream()).body()) {
                    assertEquals('Z', in.read());
                }
            }
            // Subsequent request on the 1-connection pool must succeed immediately!
            assertEquals("GET:", client.send(
                    HttpRequest.newBuilder(uriA.resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).body());

            // Slow consumer requesting 1 chunk at a time with delays receives exact byte count
            AtomicInteger totalBytes = new AtomicInteger();
            CompletableFuture<Integer> slowDone = new CompletableFuture<>();
            HttpResponse.BodyHandler<Integer> slowHandler = HttpResponse.BodyHandlers.from(info -> new HttpResponse.BodySubscriber<Integer>() {
                Flow.Subscription s;
                @Override public void onSubscribe(Flow.Subscription sub) { s = sub; sub.request(1); }
                @Override public void onNext(List<ByteBuffer> items) {
                    for (ByteBuffer b : items) {
                        totalBytes.addAndGet(b.remaining());
                    }
                    try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    s.request(1);
                }
                @Override public void onError(Throwable t) { slowDone.completeExceptionally(t); }
                @Override public void onComplete() { slowDone.complete(totalBytes.get()); }
                @Override public CompletionStage<Integer> getBody() { return slowDone; }
            });
            Integer received = client.send(
                    HttpRequest.newBuilder(uriA.resolve("/big-stream")).GET().build(),
                    slowHandler).body();
            assertEquals(Integer.valueOf(64 * 8192), received);
        }
    }

    @Test
    public void retrySafetyAndConcurrencyAndGracefulShutdownAndRedaction() throws Exception {
        // 1. Retry safety: POST and Retry-After responses are NEVER retried
        try (HttpClient retryClient = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .retryPolicy(RetryPolicy.transientStatuses(3, Duration.ZERO))
                .build()) {
            HttpResponse<String> postResp = retryClient.send(
                    HttpRequest.newBuilder(uriA.resolve("/retry-post"))
                            .POST(HttpRequest.BodyPublishers.ofString("once"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, postResp.statusCode());
            assertEquals(1, postRetryCounter.get());

            HttpResponse<String> raResp = retryClient.send(
                    HttpRequest.newBuilder(uriA.resolve("/retry-after")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, raResp.statusCode());
            assertEquals(1, retryAfterCounter.get());
        }

        // 2. Concurrent requests on bounded pool + graceful shutdown/awaitTermination
        HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .maxConnections(4)
                .maxConnectionsPerRoute(4)
                .build();
        List<CompletableFuture<HttpResponse<String>>> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            final int id = i;
            tasks.add(client.sendAsync(
                    HttpRequest.newBuilder(uriA.resolve("/echo"))
                            .POST(HttpRequest.BodyPublishers.ofString("item-" + id))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()));
        }
        client.shutdown();
        // New requests after shutdown() must fail immediately
        try {
            client.send(HttpRequest.newBuilder(uriA.resolve("/echo")).GET().build(), HttpResponse.BodyHandlers.ofString());
            fail("Expected IOException after shutdown()");
        } catch (IOException expected) {
        }
        // Previously submitted requests still finish cleanly!
        for (int i = 0; i < 20; i++) {
            HttpResponse<String> r = tasks.get(i).get(10, TimeUnit.SECONDS);
            assertEquals(200, r.statusCode());
            assertEquals("POST:item-" + i, r.body());
        }
        assertTrue("Expected graceful termination", client.awaitTermination(Duration.ofSeconds(5)));
        assertTrue(client.isTerminated());

        // 3. Header redaction & safe toString()
        HttpRequest req = HttpRequest.newBuilder(uriA.resolve("/echo"))
                .header("Authorization", "Bearer super-secret-jwt")
                .header("Cookie", "session=super-secret-cookie")
                .header("X-Public", "visible")
                .build();
        assertFalse(req.toString().contains("super-secret"));
        String headersStr = req.headers().toString();
        assertFalse("Authorization leaked in HttpHeaders.toString()!", headersStr.contains("super-secret-jwt"));
        assertFalse("Cookie leaked in HttpHeaders.toString()!", headersStr.contains("super-secret-cookie"));
        assertTrue(headersStr.contains("REDACTED"));
        assertTrue(headersStr.contains("visible"));
    }

    private static byte[] readAll(InputStream in) throws IOException {
        try (InputStream src = in; ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = src.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        }
    }
}
