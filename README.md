# Estacyl HTTP

**Modern HTTP for legacy Java.**

Estacyl HTTP is a standalone, Java 8-compatible HTTP/1.1, HTTP/2, and WebSocket client library modeled after Java 21's `java.net.http` API. It allows teams maintaining Java 8+ applications to adopt a modern, immutable, asynchronous HTTP and WebSocket API with minimal migration effort and zero leaked transport types.

## Coordinates

```xml
<dependency>
  <groupId>io.github.estacyl</groupId>
  <artifactId>estacyl-http</artifactId>
  <version>0.4.0-SNAPSHOT</version>
</dependency>
```

### Optional Conscrypt Provider (Legacy Java 8 < 8u252)

Modern Java 8 builds (`8u252+`) and Java 11–25 support TLS ALPN natively through JSSE with no extra dependencies. If you run on an older Java 8 runtime predating `8u252` and need HTTP/2 over TLS, add the optional Conscrypt dependency:

```xml
<dependency>
  <groupId>org.conscrypt</groupId>
  <artifactId>conscrypt-openjdk-uber</artifactId>
  <version>2.5.2</version>
</dependency>
```

When present on runtimes without native JDK ALPN, Estacyl HTTP automatically activates Conscrypt for default `SSLContext` connections; if neither native ALPN nor Conscrypt is available, it falls back cleanly to HTTP/1.1 without weakening TLS security.

## Highlights in 0.4.0-SNAPSHOT

- **Genuine HTTP/2 Support**: Asynchronous NIO transport (`Apache HttpClient 5` + `HttpCore 5 H2`) with ALPN negotiation, multiplexed stream reuse (`H2SharingConnPool`), automatic HTTP/1.1 fallback, accurate `HttpResponse.version()` reporting, stream cancellation, and request-level `HttpRequest.Builder.version(...)` overrides.
- **WebSocket API (`ws://` and `wss://`)**: Java 21-inspired `WebSocket`, `WebSocket.Builder`, `WebSocket.Listener`, and `WebSocketHandshakeException` supporting text/binary messages, fragmented frames (including split multi-byte UTF-8), ping/pong, close handshakes, custom headers, subprotocol negotiation, connect timeouts, receive-side demand backpressure (`request(long)`), and `CompletionStage` callback sequencing.
- **Java 21 API Parity on Java 8**:
  - `HttpClient.Version`, `HttpClient.Redirect` (`NEVER`, `NORMAL`, `ALWAYS`), `HttpClient.Builder.NO_PROXY`, `CookieHandler`, `ProxySelector`, `SSLContext`, `SSLParameters`, `Authenticator`, `Executor`, `localAddress`, `shutdown()`, `shutdownNow()`, `awaitTermination(Duration)`, `isTerminated()`.
  - `HttpRequest.Builder.version(...)`, `expectContinue(boolean)`, `HttpRequest.newBuilder(HttpRequest, BiPredicate)`, and expanded `BodyPublishers` (`ofByteArray(byte[], int, int)`, `ofByteArrays`, `ofFile`, `ofInputStream`, `fromPublisher`, `concat`).
  - `HttpResponse.request()`, `previousResponse()`, `sslSession()`, `version()`, `ResponseInfo`, `BodySubscriber<T>`, `BodySubscribers`, and expanded `BodyHandlers` (`ofFile(Path, OpenOption...)`, `ofFileDownload(Path, OpenOption...)`, `ofLines()`, `ofByteArrayConsumer`, `ofPublisher`, `fromSubscriber`, `fromLineSubscriber`, `replacing`, `buffering`, `from`).
  - `HttpTimeoutException` and `HttpConnectTimeoutException`.
  - Java 8 reactive streaming interfaces under `io.github.estacyl.http.Flow` (`Publisher`, `Subscriber`, `Subscription`, `Processor`) without polluting reserved `java.*` packages.
- **Streaming & Backpressure**: Incremental file uploads (`FileChannel`) and downloads, bounded stream upload bridges, NIO `CapacityChannel`-backed response flow control, consistent `maxResponseBytes` enforcement, and immediate connection/stream release when closing `InputStream` / `Stream<String>` bodies early.
- **Security by Default**:
  - Plain HTTP (`http://`) and plain WebSocket (`ws://`) disabled by default (`allowPlainHttp(true)` required to opt in).
  - Strict TLS certificate validation and HTTPS hostname verification (never disabled, even when custom `SSLParameters` are passed).
  - Automatic stripping of `Authorization`, `Proxy-Authorization`, and `Cookie` headers on cross-origin redirects; HTTPS-to-HTTP downgrade blocked under `Redirect.NORMAL`.
  - Strict CRLF/control-character/managed-header validation on HTTP and WebSocket headers.
  - Path-traversal protection in `BodyHandlers.ofFileDownload(...)`.
  - No automatic content decompression (prevents hidden decompression bombs) and bounded response byte limits.
  - Safe retry policy (bodyless `GET`/`HEAD`/`OPTIONS` on 502/503/504 without `Retry-After` only).
  - Sensitive credential headers (`Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`) redacted in `HttpHeaders.toString()`.
- **Backward Compatibility with 0.3.0**: Preserves 0.3.0 methods (`execute`, `status()`, `successful()`, `header(String)`, `utf8()`, `HttpHeaders` `Map` compatibility, `BodyHandler.apply(byte[])` functional interface, `MultipartBody`, `RetryPolicy`, `HttpInterceptor`, `enableCookies(boolean)`, `proxy(InetSocketAddress)`).

## Quick Examples

### HTTP/2 Request

```java
try (HttpClient client = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .followRedirects(HttpClient.Redirect.NORMAL)
        .connectTimeout(Duration.ofSeconds(10))
        .build()) {

    HttpRequest request = HttpRequest.newBuilder(URI.create("https://example.org/api"))
            .timeout(Duration.ofSeconds(15))
            .header("Accept", "application/json")
            .GET()
            .build();

    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
    System.out.println(response.version() + " " + response.statusCode());
}
```

### WebSocket Client

```java
WebSocket socket = client.newWebSocketBuilder()
        .subprotocols("chat.v2", "chat.v1")
        .connectTimeout(Duration.ofSeconds(10))
        .buildAsync(
                URI.create("wss://example.org/socket"),
                new WebSocket.Listener() {
                    @Override
                    public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                        System.out.println(data);
                        ws.request(1);
                        return CompletableFuture.completedFuture(null);
                    }
                })
        .join();

socket.sendText("hello", true).join();
socket.sendClose(WebSocket.NORMAL_CLOSURE, "bye").join();
```

### Java 8 Reactive Streaming (`io.github.estacyl.http.Flow`)

Because Java 8 does not include `java.util.concurrent.Flow`, Estacyl HTTP exposes compatible reactive interfaces in `io.github.estacyl.http.Flow` (`Flow.Publisher`, `Flow.Subscriber`, `Flow.Subscription`, `Flow.Processor`) used by `HttpRequest.BodyPublisher`, `HttpResponse.BodySubscriber`, `BodyPublishers.fromPublisher(...)`, and `BodyHandlers.ofPublisher()`.

## Building and Testing

```sh
sh checks/core.sh
mvn -B verify
```

All tests use controlled local servers (`127.0.0.1` / `localhost` with ephemeral ports and temporary keystores) and require no external internet endpoints.
