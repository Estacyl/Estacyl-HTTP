package io.github.estacyl.http;

import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Verifies source and behavioral backward compatibility for consumers upgrading from 0.3.0 to 0.4.0.
 */
public class BackwardCompatibility030Test {
    private HttpServer server;
    private URI base;

    @Before
    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v030", e -> {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            byte[] buf = new byte[512];
            int n;
            try (InputStream in = e.getRequestBody()) {
                while ((n = in.read(buf)) != -1) {
                    b.write(buf, 0, n);
                }
            }
            e.getResponseHeaders().add("X-Compat", "ok");
            byte[] out = (e.getRequestMethod() + ":" + new String(b.toByteArray(), StandardCharsets.UTF_8))
                    .getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200, out.length);
            e.getResponseBody().write(out);
            e.close();
        });
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        base = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @After
    public void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void preservesAll030PublicApisAndCustomByteArrayBodyHandlerLambda() throws Exception {
        AtomicInteger reqHook = new AtomicInteger();
        AtomicInteger respHook = new AtomicInteger();

        // 0.3.0 custom BodyHandler lambda: T apply(byte[] body) throws IOException
        HttpResponse.BodyHandler<Integer> legacyLambdaHandler = bytes -> bytes.length;

        try (HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(5))
                .maxResponseBytes(65536)
                .maxConnections(8)
                .asyncThreads(2)
                .allowPlainHttp(true)
                .enableCookies(true)
                .retryPolicy(RetryPolicy.transientStatuses(2, Duration.ofMillis(10)))
                .interceptor(new HttpInterceptor() {
                    @Override
                    public HttpRequest onRequest(HttpRequest request) {
                        reqHook.incrementAndGet();
                        return request;
                    }

                    @Override
                    public void onResponse(HttpRequest request, int status, Map<String, List<String>> headers) {
                        respHook.incrementAndGet();
                    }
                })
                .build()) {

            // 0.3.0 URL builder + json() + execute() + status() + successful() + header() + utf8()
            HttpRequest jsonReq = HttpRequest.builder(new URL(base.resolve("/v030").toString()))
                    .method("POST")
                    .json("{\"v\":\"0.3\"}")
                    .build();
            assertNotNull(jsonReq.bodyPublisher());
            assertTrue(jsonReq.bodyPublisherOptional().isPresent());

            HttpResponse<byte[]> raw = client.execute(jsonReq);
            assertEquals(200, raw.status());
            assertEquals(200, raw.statusCode());
            assertTrue(raw.successful());
            assertEquals("ok", raw.header("x-compat"));
            assertEquals("POST:{\"v\":\"0.3\"}", raw.utf8());
            // HttpHeaders implements Map<String, List<String>>
            Map<String, List<String>> mapView = raw.headers();
            assertEquals(Collections.singletonList("ok"), mapView.get("X-COMPAT"));

            // Legacy byte[] BodyHandler lambda still compiles and works
            HttpResponse<Integer> lenResp = client.send(
                    HttpRequest.newBuilder(base.resolve("/v030")).GET().build(),
                    legacyLambdaHandler);
            assertEquals(Integer.valueOf("GET:".length()), lenResp.body());

            // 0.3.0 MultipartBody + file download
            Path tmp = Files.createTempFile("estacyl-compat-", ".txt");
            try {
                MultipartBody mp = MultipartBody.newBuilder().text("k", "v").build();
                HttpResponse<Path> fileResp = client.send(
                        HttpRequest.newBuilder(base.resolve("/v030")).method("POST").multipart(mp).build(),
                        HttpResponse.BodyHandlers.ofFile(tmp));
                assertEquals(tmp, fileResp.body());
                assertTrue(new String(Files.readAllBytes(tmp), StandardCharsets.UTF_8).contains("name=\"k\""));
            } finally {
                Files.deleteIfExists(tmp);
            }

            assertEquals(3, reqHook.get());
            assertEquals(3, respHook.get());
        }

        // 0.3.0 proxy(InetSocketAddress) overload compiles and rejects port 0
        try {
            HttpClient.newBuilder().proxy(new InetSocketAddress("127.0.0.1", 0));
            fail("Expected IllegalArgumentException for proxy port 0");
        } catch (IllegalArgumentException expected) {
        }
    }
}
