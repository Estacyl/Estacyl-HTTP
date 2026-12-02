package io.github.estacyl.http;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Provider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Verifies genuine HTTP/2 ALPN negotiation, multiplexing, connection reuse, stream cancellation,
 * protocol fallback, request-level protocol preference, TLS verification, and SSLParameters.
 */
public class Http2AndTlsTest {
    private static TestTlsSupport.Bundle localhostTls;
    private static TestTlsSupport.Bundle wrongHostTls;
    private static TestTlsSupport.Bundle untrustedTls;
    private static TestH2Server h2Server;
    private static TestH2Server h1OnlyServer;

    @BeforeClass
    public static void setupServers() throws Exception {
        localhostTls = TestTlsSupport.localhost();
        wrongHostTls = TestTlsSupport.wrongHost();
        untrustedTls = TestTlsSupport.untrusted();
        h2Server = new TestH2Server(localhostTls.serverContext, HttpVersionPolicy.NEGOTIATE);
        h1OnlyServer = new TestH2Server(localhostTls.serverContext, HttpVersionPolicy.FORCE_HTTP_1);
    }

    @AfterClass
    public static void tearDownServers() {
        if (h2Server != null) {
            h2Server.close();
        }
        if (h1OnlyServer != null) {
            h1OnlyServer.close();
        }
    }

    @Test
    public void negotiatesGenuineHttp2OverTlsViaAlpn() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            assertEquals(HttpClient.Version.HTTP_2, client.version());
            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(h2Server.localhostUri().resolve("/echo"))
                            .POST(HttpRequest.BodyPublishers.ofString("hello-h2"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());

            assertEquals(200, resp.statusCode());
            assertEquals("POST:hello-h2", resp.body());
            assertEquals(HttpClient.Version.HTTP_2, resp.version());
            assertEquals("HTTP/2.0", resp.header("X-Protocol"));
            assertTrue(resp.sslSession().isPresent());
            assertTrue(resp.sslSession().get().isValid());
            assertEquals(h2Server.localhostUri().resolve("/echo"), resp.uri());
        }
    }

    @Test
    public void supportsAllHttpMethodsOverHttp2() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            for (String method : Arrays.asList("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "PROPFIND", "PURGE")) {
                HttpResponse<String> resp = client.send(
                        HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo")).method(method).build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, resp.statusCode());
                assertEquals(HttpClient.Version.HTTP_2, resp.version());
                assertEquals("HTTP/2.0", resp.header("X-Protocol"));
                assertEquals(method, resp.header("X-Method"));
                assertEquals("HEAD".equals(method) ? "" : method + ":", resp.body());
            }
        }
    }

    @Test
    public void multiplexesConcurrentRequestsOverSingleHttp2Connection() throws Exception {
        h2Server.resetCounters();
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .maxConnections(4)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            // Prime one HTTP/2 connection so subsequent requests multiplex on it.
            HttpResponse<String> warmup = client.send(
                    HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_2, warmup.version());
            int connsAfterWarmup = h2Server.acceptedConnections();
            assertEquals(1, connsAfterWarmup);

            List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
            int count = 12;
            for (int i = 0; i < count; i++) {
                HttpRequest req = HttpRequest.newBuilder(h2Server.baseUri().resolve("/multiplex"))
                        .header("X-Req-Id", String.valueOf(i))
                        .GET()
                        .build();
                futures.add(client.sendAsync(req, HttpResponse.BodyHandlers.ofString()));
            }
            for (int i = 0; i < count; i++) {
                HttpResponse<String> resp = futures.get(i).get(10, TimeUnit.SECONDS);
                assertEquals(200, resp.statusCode());
                assertEquals("ok:" + i, resp.body());
                assertEquals(HttpClient.Version.HTTP_2, resp.version());
                assertEquals("HTTP/2.0", resp.header("X-Protocol"));
            }
            // All 12 concurrent streams multiplexed on the single established HTTP/2 TCP connection!
            assertEquals("Expected HTTP/2 connection reuse/multiplexing", 1, h2Server.acceptedConnections());
            assertTrue("Expected genuine concurrent stream execution on server, got " + h2Server.maxObservedConcurrency(),
                    h2Server.maxObservedConcurrency() > 1);
        }
    }

    @Test
    public void fallsBackAutomaticallyToHttp11WhenServerDoesNotSupportHttp2() throws Exception {
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(h1OnlyServer.baseUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());

            assertEquals(200, resp.statusCode());
            assertEquals("GET:", resp.body());
            assertEquals(HttpClient.Version.HTTP_1_1, resp.version());
            assertEquals("HTTP/1.1", resp.header("X-Protocol"));
            assertTrue(resp.sslSession().isPresent());
        }
    }

    @Test
    public void honorsRequestLevelProtocolPreferenceInBothDirections() throws Exception {
        // Default HTTP_2 client overridden to HTTP_1_1 per request
        try (HttpClient h2Default = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            HttpResponse<String> r2 = h2Default.send(
                    HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_2, r2.version());
            assertEquals("HTTP/2.0", r2.header("X-Protocol"));

            HttpResponse<String> r1 = h2Default.send(
                    HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo"))
                            .version(HttpClient.Version.HTTP_1_1)
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_1_1, r1.version());
            assertEquals("HTTP/1.1", r1.header("X-Protocol"));
        }

        // Default HTTP_1_1 client overridden to HTTP_2 per request
        try (HttpClient h1Default = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .sslContext(localhostTls.trustedClientContext)
                .build()) {
            HttpResponse<String> r1 = h1Default.send(
                    HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_1_1, r1.version());
            assertEquals("HTTP/1.1", r1.header("X-Protocol"));

            HttpResponse<String> r2 = h1Default.send(
                    HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo"))
                            .version(HttpClient.Version.HTTP_2)
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_2, r2.version());
            assertEquals("HTTP/2.0", r2.header("X-Protocol"));
        }
    }

    @Test
    public void cancelsHttp2StreamWithoutBreakingConnection() throws Exception {
        try (TestH2Server localH2 = new TestH2Server(localhostTls.serverContext, HttpVersionPolicy.NEGOTIATE);
             HttpClient client = HttpClient.newBuilder()
                     .version(HttpClient.Version.HTTP_2)
                     .sslContext(localhostTls.trustedClientContext)
                     .build()) {
            CompletableFuture<HttpResponse<String>> slow = client.sendAsync(
                    HttpRequest.newBuilder(localH2.baseUri().resolve("/slow")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertTrue(localH2.awaitSlowStarted(5, TimeUnit.SECONDS));
            assertTrue(slow.cancel(true));
            assertTrue(slow.isCancelled());
            localH2.releaseSlow();

            HttpResponse<String> after = client.send(
                    HttpRequest.newBuilder(localH2.baseUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, after.statusCode());
            assertEquals(HttpClient.Version.HTTP_2, after.version());
        }
    }

    @Test
    public void streamsLargeDownloadAndUploadOverHttp2() throws Exception {
        Path uploadFile = Files.createTempFile("estacyl-h2-up-", ".bin");
        Path downloadFile = Files.createTempFile("estacyl-h2-down-", ".bin");
        try {
            byte[] payload = new byte[200 * 1024];
            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) ('a' + (i % 26));
            }
            Files.write(uploadFile, payload);

            try (HttpClient client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_2)
                    .maxResponseBytes(1024 * 1024)
                    .sslContext(localhostTls.trustedClientContext)
                    .build()) {
                HttpResponse<Path> resp = client.send(
                        HttpRequest.newBuilder(h2Server.baseUri().resolve("/echo"))
                                .POST(HttpRequest.BodyPublishers.ofFile(uploadFile))
                                .build(),
                        HttpResponse.BodyHandlers.ofFile(downloadFile));
                assertEquals(200, resp.statusCode());
                assertEquals(HttpClient.Version.HTTP_2, resp.version());
                byte[] expected = ("POST:" + new String(payload, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
                assertArrayEquals(expected, Files.readAllBytes(downloadFile));
            }
        } finally {
            Files.deleteIfExists(uploadFile);
            Files.deleteIfExists(downloadFile);
        }
    }

    @Test
    public void rejectsUntrustedCertificate() throws Exception {
        // Client trusts localhostTls, server presents untrustedTls (different self-signed cert)
        try (TestH2Server untrustedServer = new TestH2Server(untrustedTls.serverContext, HttpVersionPolicy.NEGOTIATE);
             HttpClient client = HttpClient.newBuilder()
                     .sslContext(localhostTls.trustedClientContext)
                     .connectTimeout(Duration.ofSeconds(3))
                     .build()) {
            try {
                client.send(HttpRequest.newBuilder(untrustedServer.baseUri().resolve("/echo")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                fail("Expected TLS rejection for untrusted certificate");
            } catch (SSLException expected) {
                // expected
            } catch (IOException expected) {
                assertTrue("Expected SSL failure, got: " + expected, containsSslCause(expected));
            }
        }
    }

    @Test
    public void rejectsWrongHostnameEvenWhenCertificateIsTrusted() throws Exception {
        // Server cert is valid for wrong.example.test only, but we connect to 127.0.0.1
        try (TestH2Server badHostServer = new TestH2Server(wrongHostTls.serverContext, HttpVersionPolicy.NEGOTIATE);
             HttpClient client = HttpClient.newBuilder()
                     .sslContext(wrongHostTls.trustedClientContext)
                     // Attempt to clear endpoint identification via SSLParameters — library must STILL enforce HTTPS verification!
                     .sslParameters(new SSLParameters())
                     .connectTimeout(Duration.ofSeconds(3))
                     .build()) {
            try {
                client.send(HttpRequest.newBuilder(badHostServer.baseUri().resolve("/echo")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                fail("Expected hostname verification failure");
            } catch (IOException expected) {
                assertTrue("Expected SSL/hostname verification error, got: " + expected, containsSslCause(expected));
            }
        }
    }

    @Test
    public void appliesCustomSslParameters() throws Exception {
        SSLParameters params = new SSLParameters();
        params.setProtocols(new String[]{"TLSv1.2"});
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(localhostTls.trustedClientContext)
                .sslParameters(params)
                .build()) {
            // Defensive copy check
            params.setProtocols(new String[]{"SSLv3"});
            assertArrayEquals(new String[]{"TLSv1.2"}, client.sslParameters().getProtocols());

            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(h2Server.localhostUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, resp.statusCode());
            assertEquals(HttpClient.Version.HTTP_2, resp.version());
            assertTrue(resp.sslSession().isPresent());
            assertEquals("TLSv1.2", resp.sslSession().get().getProtocol());
        }
    }

    @Test
    public void negotiatesHttp2WithOptionalConscryptProviderWhenAvailable() throws Exception {
        Assume.assumeTrue("Conscrypt native library not available on this platform", InternalAlpnTlsStrategy.isConscryptAvailable());
        Class<?> conscryptClass = Class.forName("org.conscrypt.Conscrypt");
        Provider provider = (Provider) conscryptClass.getMethod("newProvider").invoke(null);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(localhostTls.keyStore);
        SSLContext conscryptCtx = SSLContext.getInstance("TLS", provider);
        conscryptCtx.init(null, tmf.getTrustManagers(), null);

        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .sslContext(conscryptCtx)
                .build()) {
            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(h2Server.localhostUri().resolve("/echo")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, resp.statusCode());
            assertEquals(HttpClient.Version.HTTP_2, resp.version());
            assertEquals("HTTP/2.0", resp.header("X-Protocol"));
        }
    }

    private static boolean containsSslCause(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof SSLException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }
}
