package io.github.estacyl.http;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import org.java_websocket.drafts.Draft;
import org.java_websocket.drafts.Draft_6455;
import org.java_websocket.framing.BinaryFrame;
import org.java_websocket.framing.ContinuousFrame;
import org.java_websocket.framing.PingFrame;
import org.java_websocket.framing.TextFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.protocols.IProtocol;
import org.java_websocket.protocols.Protocol;
import org.java_websocket.server.DefaultSSLWebSocketServerFactory;
import org.java_websocket.server.WebSocketServer;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Comprehensive local RFC 6455 WebSocket tests covering ws://, wss://, text/binary messages,
 * fragmented frames (including split multi-byte UTF-8), ping/pong, subprotocols, custom headers,
 * close handshake, receive-side demand backpressure, CompletionStage ordering, timeouts, and TLS errors.
 */
public class WebSocketTest {
    private static TestTlsSupport.Bundle localhostTls;
    private static TestTlsSupport.Bundle untrustedTls;
    private static TestTlsSupport.Bundle wrongHostTls;
    private static TestWsServer wsServer;
    private static TestWsServer wssServer;

    @BeforeClass
    public static void startServers() throws Exception {
        localhostTls = TestTlsSupport.localhost();
        untrustedTls = TestTlsSupport.untrusted();
        wrongHostTls = TestTlsSupport.wrongHost();
        wsServer = new TestWsServer(null);
        wsServer.startAndWait();
        wssServer = new TestWsServer(localhostTls.serverContext);
        wssServer.startAndWait();
    }

    @AfterClass
    public static void stopServers() throws Exception {
        if (wsServer != null) {
            wsServer.stop(1000);
        }
        if (wssServer != null) {
            wssServer.stop(1000);
        }
    }

    @Test
    public void textAndBinaryEchoAndSubprotocolAndHeadersOverWss() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            BlockingQueue<String> texts = new LinkedBlockingQueue<>();
            BlockingQueue<byte[]> binaries = new LinkedBlockingQueue<>();
            CompletableFuture<Integer> closedCode = new CompletableFuture<>();
            AtomicBoolean openedFirst = new AtomicBoolean();
            AtomicBoolean messageBeforeOpen = new AtomicBoolean();

            WebSocket socket = client.newWebSocketBuilder()
                    .header("X-Custom-Token", "estacyl-token")
                    .subprotocols("chat.v2", "chat.v1")
                    .connectTimeout(Duration.ofSeconds(5))
                    .buildAsync(URI.create("wss://localhost:" + wssServer.getPort() + "/echo"), new WebSocket.Listener() {
                        @Override
                        public void onOpen(WebSocket ws) {
                            openedFirst.set(true);
                            ws.request(1);
                        }

                        @Override
                        public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                            if (!openedFirst.get()) {
                                messageBeforeOpen.set(true);
                            }
                            texts.add(data.toString() + ":" + last);
                            ws.request(1);
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
                            byte[] b = new byte[data.remaining()];
                            data.get(b);
                            binaries.add(b);
                            ws.request(1);
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason) {
                            closedCode.complete(statusCode);
                            return CompletableFuture.completedFuture(null);
                        }
                    })
                    .get(5, TimeUnit.SECONDS);

            assertTrue(openedFirst.get());
            assertFalse(messageBeforeOpen.get());
            assertEquals("chat.v1", socket.getSubprotocol());
            assertEquals("estacyl-token", wssServer.lastHeader.get());

            socket.sendText("hello-wss", true).get(5, TimeUnit.SECONDS);
            assertEquals("echo:hello-wss:true", texts.poll(5, TimeUnit.SECONDS));

            byte[] binPayload = new byte[]{1, 2, 3, 4, 5, 6, 7, 8};
            ByteBuffer bb = ByteBuffer.wrap(binPayload);
            socket.sendBinary(bb, true).get(5, TimeUnit.SECONDS);
            assertEquals("ByteBuffer should be consumed on send", 0, bb.remaining());
            assertArrayEquals(binPayload, binaries.poll(5, TimeUnit.SECONDS));

            socket.sendClose(WebSocket.NORMAL_CLOSURE, "goodbye").get(5, TimeUnit.SECONDS);
            assertTrue(socket.isOutputClosed());
            assertEquals(Integer.valueOf(WebSocket.NORMAL_CLOSURE), closedCode.get(5, TimeUnit.SECONDS));
            assertTrue(socket.isInputClosed());
        }
    }

    @Test
    public void fragmentedSendAndReceiveIncludingSplitUtf8() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .allowPlainHttp(true)
                .build()) {
            List<String> textFragments = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch allReceived = new CountDownLatch(1);
            StringBuilder assembled = new StringBuilder();

            WebSocket ws = client.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + wsServer.getPort() + "/frag"), new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
                            textFragments.add(data.toString() + "|" + last);
                            assembled.append(data);
                            if (last && assembled.toString().startsWith("srv:")) {
                                allReceived.countDown();
                            }
                            socket.request(1);
                            return null;
                        }
                    })
                    .get(5, TimeUnit.SECONDS);

            // Client sends fragmented text in 3 frames (with interleaved ping!)
            ws.sendText("part1-", false).get(5, TimeUnit.SECONDS);
            // Interleaving binary during text fragment must fail with IllegalStateException
            try {
                ws.sendBinary(ByteBuffer.wrap(new byte[]{1}), true).get(5, TimeUnit.SECONDS);
                fail("Expected IllegalStateException for interleaved binary");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof IllegalStateException);
            }
            ws.sendText("part2-", false).get(5, TimeUnit.SECONDS);
            ws.sendText("part3", true).get(5, TimeUnit.SECONDS);

            assertTrue("Timed out waiting for fragmented server response", allReceived.await(5, TimeUnit.SECONDS));
            // Server replies with fragmented frames splitting multi-byte UTF-8 "café€" across frame boundary!
            assertEquals("srv:part1-part2-part3-café€", assembled.toString());
            assertTrue("Expected multiple fragments, got " + textFragments, textFragments.size() >= 2);
            assertTrue(textFragments.get(0).endsWith("|false"));
            assertTrue(textFragments.get(textFragments.size() - 1).endsWith("|true"));

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void pingAndPongBidirectional() throws Exception {
        try (HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build()) {
            CompletableFuture<String> pongReceived = new CompletableFuture<>();
            CompletableFuture<String> serverPingReceived = new CompletableFuture<>();

            WebSocket ws = client.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + wsServer.getPort() + "/ping"), new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onPong(WebSocket socket, ByteBuffer message) {
                            pongReceived.complete(StandardCharsets.UTF_8.decode(message).toString());
                            socket.request(1);
                            return null;
                        }

                        @Override
                        public CompletionStage<?> onPing(WebSocket socket, ByteBuffer message) {
                            serverPingReceived.complete(StandardCharsets.UTF_8.decode(message).toString());
                            socket.request(1);
                            return null;
                        }
                    })
                    .get(5, TimeUnit.SECONDS);

            // Ping payload > 125 bytes must fail with IllegalArgumentException
            try {
                ws.sendPing(ByteBuffer.allocate(126)).get(5, TimeUnit.SECONDS);
                fail("Expected IllegalArgumentException for oversized ping");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof IllegalArgumentException);
            }

            ws.sendPing(ByteBuffer.wrap("client-ping".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS);
            assertEquals("client-ping", pongReceived.get(5, TimeUnit.SECONDS));

            // Ask server to send us a Ping frame
            ws.sendText("send-me-ping", true).get(5, TimeUnit.SECONDS);
            assertEquals("server-ping", serverPingReceived.get(5, TimeUnit.SECONDS));

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void receiveDemandManagementAndCompletionStageSequencing() throws Exception {
        try (HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build()) {
            AtomicInteger delivered = new AtomicInteger();
            List<String> received = Collections.synchronizedList(new ArrayList<>());
            CompletableFuture<Void> releaseFirst = new CompletableFuture<>();
            CountDownLatch firstArrived = new CountDownLatch(1);
            CountDownLatch threeArrived = new CountDownLatch(1);
            CountDownLatch allFiveArrived = new CountDownLatch(1);

            WebSocket ws = client.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + wsServer.getPort() + "/burst"), new WebSocket.Listener() {
                        @Override
                        public void onOpen(WebSocket socket) {
                            // Explicitly request only 1 message!
                            socket.request(1);
                        }

                        @Override
                        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
                            received.add(data.toString());
                            int n = delivered.incrementAndGet();
                            if (n == 1) {
                                firstArrived.countDown();
                                // Do NOT call request(1) yet AND return an incomplete stage!
                                return releaseFirst;
                            }
                            if (n >= 3) {
                                threeArrived.countDown();
                            }
                            if (n >= 5) {
                                allFiveArrived.countDown();
                            }
                            return CompletableFuture.completedFuture(null);
                        }
                    })
                    .get(5, TimeUnit.SECONDS);

            ws.sendText("burst:5", true).get(5, TimeUnit.SECONDS);
            assertTrue(firstArrived.await(5, TimeUnit.SECONDS));

            // Even if we add demand BEFORE releaseFirst completes, message #2 MUST wait for CompletionStage!
            ws.request(2);
            Thread.sleep(150);
            assertEquals("Message #2 must not overlap incomplete CompletionStage", 1, delivered.get());

            // Completing releaseFirst allows exactly the 2 requested messages (#2 and #3) to be delivered!
            releaseFirst.complete(null);
            assertTrue(threeArrived.await(5, TimeUnit.SECONDS));
            Thread.sleep(150);
            assertEquals("Only 3 messages should be delivered with total demand 3", 3, delivered.get());

            // Request remaining 2 messages (#4 and #5)
            ws.request(2);
            assertTrue(allFiveArrived.await(5, TimeUnit.SECONDS));
            assertEquals(Arrays.asList("msg-0", "msg-1", "msg-2", "msg-3", "msg-4"), received);

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "ok").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void rejectsPlainWsWhenPlainHttpDisabledAndValidatesInputs() throws Exception {
        try (HttpClient secureOnly = HttpClient.newHttpClient()) {
            try {
                secureOnly.newWebSocketBuilder()
                        .buildAsync(URI.create("ws://127.0.0.1:" + wsServer.getPort() + "/echo"), new WebSocket.Listener() {})
                        .get(5, TimeUnit.SECONDS);
                fail("Expected plain ws:// rejection when allowPlainHttp is false");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof IOException);
            }

            // Header CRLF & reserved header validation
            try {
                secureOnly.newWebSocketBuilder().header("X-Bad", "a\r\nb");
                fail("Expected IllegalArgumentException for CRLF header");
            } catch (IllegalArgumentException expected) {
            }
            try {
                secureOnly.newWebSocketBuilder().header("Sec-WebSocket-Key", "abc");
                fail("Expected IllegalArgumentException for reserved WebSocket header");
            } catch (IllegalArgumentException expected) {
            }
            try {
                secureOnly.newWebSocketBuilder().subprotocols("dup", "dup");
                fail("Expected IllegalArgumentException for duplicate subprotocol");
            } catch (IllegalArgumentException expected) {
            }
        }
    }

    @Test
    public void rejectsInvalidCertAndWrongHostnameOnWss() throws Exception {
        TestWsServer untrustedWs = new TestWsServer(untrustedTls.serverContext);
        TestWsServer wrongHostWs = new TestWsServer(wrongHostTls.serverContext);
        untrustedWs.startAndWait();
        wrongHostWs.startAndWait();
        try (HttpClient client = HttpClient.newBuilder()
                .sslContext(localhostTls.trustedClientContext)
                .build();
             HttpClient wrongHostClient = HttpClient.newBuilder()
                     .sslContext(wrongHostTls.trustedClientContext)
                     .build()) {
            try {
                client.newWebSocketBuilder()
                        .buildAsync(URI.create("wss://127.0.0.1:" + untrustedWs.getPort() + "/echo"), new WebSocket.Listener() {})
                        .get(5, TimeUnit.SECONDS);
                fail("Expected SSLException for untrusted wss cert");
            } catch (ExecutionException expected) {
                assertTrue("Expected SSLException, got " + expected.getCause(), expected.getCause() instanceof SSLException);
            }

            try {
                wrongHostClient.newWebSocketBuilder()
                        .buildAsync(URI.create("wss://127.0.0.1:" + wrongHostWs.getPort() + "/echo"), new WebSocket.Listener() {})
                        .get(5, TimeUnit.SECONDS);
                fail("Expected SSLException for wrong-hostname wss cert");
            } catch (ExecutionException expected) {
                assertTrue("Expected SSLException, got " + expected.getCause(), expected.getCause() instanceof SSLException);
            }
        } finally {
            untrustedWs.stop(1000);
            wrongHostWs.stop(1000);
        }
    }

    @Test
    public void reportsHandshakeRejectionAndConnectTimeout() throws Exception {
        // 1. Server that rejects upgrade with HTTP 403 Forbidden
        try (ServerSocket rejectServer = new ServerSocket(0, 10, java.net.InetAddress.getByName("127.0.0.1"));
             HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build()) {
            Thread responder = new Thread(() -> {
                try (Socket s = rejectServer.accept()) {
                    s.getInputStream().read(new byte[1024]);
                    s.getOutputStream().write(("HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied")
                            .getBytes(StandardCharsets.UTF_8));
                    s.getOutputStream().flush();
                } catch (IOException ignored) {
                }
            });
            responder.setDaemon(true);
            responder.start();

            try {
                client.newWebSocketBuilder()
                        .buildAsync(URI.create("ws://127.0.0.1:" + rejectServer.getLocalPort() + "/denied"),
                                new WebSocket.Listener() {})
                        .get(5, TimeUnit.SECONDS);
                fail("Expected WebSocketHandshakeException");
            } catch (ExecutionException expected) {
                assertTrue("Expected WebSocketHandshakeException, got " + expected.getCause(),
                        expected.getCause() instanceof WebSocketHandshakeException);
                WebSocketHandshakeException whe = (WebSocketHandshakeException) expected.getCause();
                assertNotNull(whe.getResponse());
                assertEquals(403, whe.getResponse().statusCode());
            }
        }

        // 2. Server that accepts TCP but never responds -> connectTimeout fires HttpConnectTimeoutException
        try (ServerSocket silentServer = new ServerSocket(0, 10, java.net.InetAddress.getByName("127.0.0.1"));
             HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build()) {
            Thread acceptor = new Thread(() -> {
                try (Socket s = silentServer.accept()) {
                    Thread.sleep(3000);
                } catch (Exception ignored) {
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();

            try {
                client.newWebSocketBuilder()
                        .connectTimeout(Duration.ofMillis(200))
                        .buildAsync(URI.create("ws://127.0.0.1:" + silentServer.getLocalPort() + "/hang"),
                                new WebSocket.Listener() {})
                        .get(5, TimeUnit.SECONDS);
                fail("Expected HttpConnectTimeoutException");
            } catch (ExecutionException expected) {
                assertTrue("Expected HttpConnectTimeoutException, got " + expected.getCause(),
                        expected.getCause() instanceof HttpConnectTimeoutException);
            }
        }
    }

    @Test
    public void abortAndClientShutdownCleanUpActiveWebSockets() throws Exception {
        HttpClient client = HttpClient.newBuilder().allowPlainHttp(true).build();
        WebSocket ws = client.newWebSocketBuilder()
                .buildAsync(URI.create("ws://127.0.0.1:" + wsServer.getPort() + "/echo"), new WebSocket.Listener() {})
                .get(5, TimeUnit.SECONDS);

        // Invalid close code validation
        try {
            ws.sendClose(1006, "bad").get(5, TimeUnit.SECONDS);
            fail("Expected IllegalArgumentException for reserved close code 1006");
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() instanceof IllegalArgumentException);
        }

        client.shutdownNow();
        assertTrue(ws.isOutputClosed());
        assertTrue(ws.isInputClosed());
        try {
            ws.sendText("after-abort", true).get(5, TimeUnit.SECONDS);
            fail("Expected IOException after abort");
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() instanceof IOException);
        }
    }

    private static final class TestWsServer extends WebSocketServer {
        private final CountDownLatch started = new CountDownLatch(1);
        final AtomicReference<String> lastHeader = new AtomicReference<>();

        TestWsServer(SSLContext sslContext) {
            super(new InetSocketAddress("127.0.0.1", 0), createDrafts());
            setReuseAddr(true);
            setDaemon(true);
            if (sslContext != null) {
                setWebSocketFactory(new DefaultSSLWebSocketServerFactory(sslContext));
            }
        }

        private static List<Draft> createDrafts() {
            List<IProtocol> protocols = Arrays.asList(new Protocol("chat.v1"), new Protocol(""));
            return Collections.singletonList(new Draft_6455(Collections.emptyList(), protocols));
        }

        void startAndWait() throws InterruptedException {
            start();
            assertTrue("WebSocket test server failed to start", started.await(5, TimeUnit.SECONDS));
        }

        @Override
        public void onStart() {
            started.countDown();
        }

        @Override
        public void onOpen(org.java_websocket.WebSocket conn, ClientHandshake handshake) {
            if (handshake.hasFieldValue("X-Custom-Token")) {
                lastHeader.set(handshake.getFieldValue("X-Custom-Token"));
            }
        }

        @Override
        public void onMessage(org.java_websocket.WebSocket conn, String message) {
            String path = conn.getResourceDescriptor();
            if ("/frag".equals(path)) {
                byte[] full = ("srv:" + message + "-café€").getBytes(StandardCharsets.UTF_8);
                // Intentionally split right inside the 3-byte UTF-8 euro sign ('€' = E2 82 AC)!
                int split = full.length - 2;
                TextFrame first = new TextFrame();
                first.setFin(false);
                first.setPayload(ByteBuffer.wrap(Arrays.copyOfRange(full, 0, split)));
                ContinuousFrame second = new ContinuousFrame();
                second.setFin(true);
                second.setPayload(ByteBuffer.wrap(Arrays.copyOfRange(full, split, full.length)));
                conn.sendFrame(first);
                conn.sendFrame(second);
            } else if ("/ping".equals(path) && "send-me-ping".equals(message)) {
                PingFrame ping = new PingFrame();
                ping.setPayload(ByteBuffer.wrap("server-ping".getBytes(StandardCharsets.UTF_8)));
                conn.sendFrame(ping);
            } else if ("/burst".equals(path) && message.startsWith("burst:")) {
                int count = Integer.parseInt(message.substring("burst:".length()));
                for (int i = 0; i < count; i++) {
                    conn.send("msg-" + i);
                }
            } else {
                conn.send("echo:" + message);
            }
        }

        @Override
        public void onMessage(org.java_websocket.WebSocket conn, ByteBuffer message) {
            byte[] copy = new byte[message.remaining()];
            message.get(copy);
            BinaryFrame bf = new BinaryFrame();
            bf.setFin(true);
            bf.setPayload(ByteBuffer.wrap(copy));
            conn.sendFrame(bf);
        }

        @Override
        public void onClose(org.java_websocket.WebSocket conn, int code, String reason, boolean remote) {
        }

        @Override
        public void onError(org.java_websocket.WebSocket conn, Exception ex) {
        }
    }
}
