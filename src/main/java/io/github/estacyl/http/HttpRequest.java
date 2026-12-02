package io.github.estacyl.http;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Supplier;

/**
 * Immutable HTTP request modeled after Java 21 {@code java.net.http.HttpRequest}.
 * Bodies supplied by streams/files are read on each send.
 */
public final class HttpRequest {
    private final URI uri;
    private final String method;
    private final HttpHeaders headers;
    private final BodyPublisher body;
    private final Duration timeout;
    private final HttpClient.Version version;
    private final boolean expectContinue;

    private HttpRequest(Builder b) {
        this.uri = b.uri;
        this.method = b.method;
        this.headers = HttpHeaders.copy(b.headers);
        this.body = "TRACE".equalsIgnoreCase(b.method) && b.body == BodyPublishers.EMPTY ? null : b.body;
        this.timeout = b.timeout;
        this.version = b.version;
        this.expectContinue = b.expectContinue;
    }

    public static Builder newBuilder(URI uri) {
        return new Builder(uri);
    }

    public static Builder newBuilder() {
        return new Builder(null);
    }

    /**
     * Creates a {@code Builder} whose initial state is copied from an existing {@code HttpRequest},
     * retaining only headers accepted by {@code filter}.
     */
    public static Builder newBuilder(HttpRequest request, BiPredicate<String, String> filter) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(filter, "filter");
        Builder b = new Builder(request.uri);
        b.method = request.method;
        b.body = request.body;
        b.timeout = request.timeout;
        b.version = request.version;
        b.expectContinue = request.expectContinue;
        for (Map.Entry<String, List<String>> e : request.headers.map().entrySet()) {
            for (String v : e.getValue()) {
                if (filter.test(e.getKey(), v)) {
                    b.header(e.getKey(), v);
                }
            }
        }
        return b;
    }

    public static Builder builder(URL url) {
        Objects.requireNonNull(url, "url");
        try {
            return newBuilder(url.toURI());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid URL", e);
        }
    }

    public URI uri() {
        return uri;
    }

    public String method() {
        return method;
    }

    public HttpHeaders headers() {
        return headers;
    }

    public BodyPublisher bodyPublisher() {
        return body;
    }

    public Optional<BodyPublisher> bodyPublisherOptional() {
        return Optional.ofNullable(body);
    }

    public Optional<Duration> timeout() {
        return Optional.ofNullable(timeout);
    }

    public Optional<HttpClient.Version> version() {
        return Optional.ofNullable(version);
    }

    public boolean expectContinue() {
        return expectContinue;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof HttpRequest)) {
            return false;
        }
        HttpRequest other = (HttpRequest) obj;
        return method.equals(other.method)
                && uri.equals(other.uri)
                && headers.equals(other.headers);
    }

    @Override
    public int hashCode() {
        return method.hashCode() + uri.hashCode() + headers.hashCode();
    }

    @Override
    public String toString() {
        return uri + " " + method;
    }

    /**
     * A publisher of HTTP request body bytes.
     * Supports both 0.3.0 stream consumption ({@link #openStream()}) and reactive {@link Flow.Publisher} consumption.
     */
    public interface BodyPublisher extends Flow.Publisher<ByteBuffer> {
        long contentLength() throws IOException;

        InputStream openStream() throws IOException;

        /**
         * Returns {@code true} if this body publisher can safely be re-read on another request
         * (for example, during a 307/308 redirect). Defaults to {@code false}.
         */
        default boolean isRepeatable() {
            return false;
        }

        @Override
        default void subscribe(Flow.Subscriber<? super ByteBuffer> subscriber) {
            Objects.requireNonNull(subscriber, "subscriber");
            final InputStream stream;
            try {
                stream = openStream();
                if (stream == null) {
                    throw new IOException("Body publisher returned null stream");
                }
            } catch (Throwable t) {
                subscriber.onSubscribe(new Flow.Subscription() {
                    @Override public void request(long n) {}
                    @Override public void cancel() {}
                });
                subscriber.onError(t);
                return;
            }
            subscriber.onSubscribe(new InputStreamSubscription(stream, subscriber));
        }
    }

    /** Internal marker for file-backed body publishers so NIO transport can stream via FileChannel. */
    interface FileBodyPublisher extends BodyPublisher {
        Path filePath();
    }

    /** Internal marker for byte-array-backed body publishers for zero-thread non-blocking NIO writes. */
    interface ByteArrayBodyPublisher extends BodyPublisher {
        byte[] bytes();
        int offset();
        int length();
    }

    /** Internal marker for reactive Flow-backed body publishers for direct non-blocking NIO writes. */
    interface ReactiveBodyPublisher extends BodyPublisher {
        Flow.Publisher<? extends ByteBuffer> delegate();
    }

    private static final class InputStreamSubscription implements Flow.Subscription {
        private static final int CHUNK_SIZE = 16 * 1024;
        private final InputStream stream;
        private final Flow.Subscriber<? super ByteBuffer> subscriber;
        private final AtomicLong demand = new AtomicLong();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean draining = new AtomicBoolean();

        InputStreamSubscription(InputStream stream, Flow.Subscriber<? super ByteBuffer> subscriber) {
            this.stream = stream;
            this.subscriber = subscriber;
        }

        @Override
        public void request(long n) {
            if (cancelled.get()) {
                return;
            }
            if (n <= 0) {
                cancel();
                subscriber.onError(new IllegalArgumentException("Non-positive subscription request: " + n));
                return;
            }
            addDemand(demand, n);
            drain();
        }

        @Override
        public void cancel() {
            if (cancelled.compareAndSet(false, true)) {
                closeQuietly(stream);
            }
        }

        private void drain() {
            if (!draining.compareAndSet(false, true)) {
                return;
            }
            try {
                while (!cancelled.get()) {
                    long d = demand.get();
                    if (d <= 0) {
                        draining.set(false);
                        if (demand.get() > 0 && !cancelled.get() && draining.compareAndSet(false, true)) {
                            continue;
                        }
                        return;
                    }
                    byte[] buf = new byte[CHUNK_SIZE];
                    int read;
                    try {
                        read = stream.read(buf);
                    } catch (Throwable t) {
                        cancelled.set(true);
                        closeQuietly(stream);
                        subscriber.onError(t);
                        return;
                    }
                    if (read < 0) {
                        cancelled.set(true);
                        closeQuietly(stream);
                        subscriber.onComplete();
                        return;
                    }
                    if (read == 0) {
                        continue;
                    }
                    if (d != Long.MAX_VALUE) {
                        demand.decrementAndGet();
                    }
                    try {
                        subscriber.onNext(ByteBuffer.wrap(buf, 0, read));
                    } catch (Throwable t) {
                        cancelled.set(true);
                        closeQuietly(stream);
                        subscriber.onError(t);
                        return;
                    }
                }
            } finally {
                draining.set(false);
            }
        }

        private static void addDemand(AtomicLong target, long n) {
            while (true) {
                long cur = target.get();
                long next = (cur == Long.MAX_VALUE || n > Long.MAX_VALUE - cur) ? Long.MAX_VALUE : cur + n;
                if (target.compareAndSet(cur, next)) {
                    return;
                }
            }
        }

        private static void closeQuietly(Closeable c) {
            try {
                c.close();
            } catch (IOException ignored) {
            }
        }
    }

    public static final class BodyPublishers {
        private BodyPublishers() {}

        static final BodyPublisher EMPTY = ofByteArray(new byte[0]);

        public static BodyPublisher noBody() {
            return EMPTY;
        }

        public static BodyPublisher ofString(String value) {
            return ofString(value, StandardCharsets.UTF_8);
        }

        public static BodyPublisher ofString(String value, Charset charset) {
            Objects.requireNonNull(value, "body");
            Objects.requireNonNull(charset, "charset");
            return ofByteArray(value.getBytes(charset));
        }

        public static BodyPublisher ofByteArray(byte[] value) {
            Objects.requireNonNull(value, "buf");
            return ofByteArray(value, 0, value.length);
        }

        public static BodyPublisher ofByteArray(byte[] value, int offset, int length) {
            Objects.requireNonNull(value, "buf");
            if (offset < 0 || length < 0 || offset > value.length - length) {
                throw new IndexOutOfBoundsException("Invalid offset/length for array of length " + value.length);
            }
            final byte[] copy = Arrays.copyOfRange(value, offset, offset + length);
            return new ByteArrayBodyPublisher() {
                @Override public long contentLength() { return copy.length; }
                @Override public InputStream openStream() { return new ByteArrayInputStream(copy); }
                @Override public boolean isRepeatable() { return true; }
                @Override public byte[] bytes() { return copy; }
                @Override public int offset() { return 0; }
                @Override public int length() { return copy.length; }
            };
        }

        public static BodyPublisher ofByteArrays(Iterable<byte[]> iter) {
            Objects.requireNonNull(iter, "iter");
            return new BodyPublisher() {
                @Override
                public long contentLength() {
                    return -1;
                }

                @Override
                public InputStream openStream() throws IOException {
                    final Iterator<byte[]> it = Objects.requireNonNull(iter.iterator(), "iterator");
                    return new InputStream() {
                        private byte[] current;
                        private int pos;
                        private boolean closed;

                        @Override
                        public int read() throws IOException {
                            byte[] b = new byte[1];
                            int n = read(b, 0, 1);
                            return n < 0 ? -1 : b[0] & 0xFF;
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            Objects.requireNonNull(b);
                            if (off < 0 || len < 0 || len > b.length - off) {
                                throw new IndexOutOfBoundsException();
                            }
                            if (len == 0) {
                                return 0;
                            }
                            if (closed) {
                                throw new IOException("Stream closed");
                            }
                            while (current == null || pos >= current.length) {
                                if (!it.hasNext()) {
                                    return -1;
                                }
                                current = it.next();
                                pos = 0;
                                if (current == null) {
                                    throw new IOException("Iterable returned null byte[]");
                                }
                            }
                            int toCopy = Math.min(len, current.length - pos);
                            System.arraycopy(current, pos, b, off, toCopy);
                            pos += toCopy;
                            return toCopy;
                        }

                        @Override
                        public void close() {
                            closed = true;
                            current = null;
                        }
                    };
                }
            };
        }

        public static BodyPublisher ofFile(Path file) {
            final Path path = Objects.requireNonNull(file, "path").toAbsolutePath();
            return new FileBodyPublisher() {
                @Override public Path filePath() { return path; }
                @Override public long contentLength() throws IOException { return Files.size(path); }
                @Override public InputStream openStream() throws IOException { return Files.newInputStream(path); }
                @Override public boolean isRepeatable() { return true; }
            };
        }

        public static BodyPublisher ofInputStream(Supplier<? extends InputStream> supplier) {
            Objects.requireNonNull(supplier, "streamSupplier");
            return new BodyPublisher() {
                @Override public long contentLength() { return -1; }
                @Override public InputStream openStream() throws IOException {
                    InputStream in = supplier.get();
                    if (in == null) {
                        throw new IOException("Body supplier returned null");
                    }
                    return in;
                }
            };
        }

        public static BodyPublisher fromPublisher(Flow.Publisher<? extends ByteBuffer> publisher) {
            Objects.requireNonNull(publisher, "publisher");
            return fromPublisherInternal(publisher, -1L);
        }

        public static BodyPublisher fromPublisher(Flow.Publisher<? extends ByteBuffer> publisher, long contentLength) {
            Objects.requireNonNull(publisher, "publisher");
            if (contentLength < 1) {
                throw new IllegalArgumentException("non-positive contentLength: " + contentLength);
            }
            return fromPublisherInternal(publisher, contentLength);
        }

        private static BodyPublisher fromPublisherInternal(Flow.Publisher<? extends ByteBuffer> publisher, long contentLength) {
            return new ReactiveBodyPublisher() {
                @Override
                public Flow.Publisher<? extends ByteBuffer> delegate() {
                    return publisher;
                }

                @Override
                public long contentLength() {
                    return contentLength;
                }

                @Override
                public void subscribe(Flow.Subscriber<? super ByteBuffer> subscriber) {
                    publisher.subscribe(subscriber);
                }

                @Override
                public InputStream openStream() {
                    return new PublisherInputStream(publisher);
                }
            };
        }

        public static BodyPublisher concat(BodyPublisher... publishers) {
            Objects.requireNonNull(publishers, "publishers");
            if (publishers.length == 0) {
                return noBody();
            }
            final List<BodyPublisher> list = new ArrayList<>(publishers.length);
            for (BodyPublisher p : publishers) {
                list.add(Objects.requireNonNull(p, "publisher"));
            }
            if (list.size() == 1) {
                return list.get(0);
            }
            return new BodyPublisher() {
                @Override
                public long contentLength() throws IOException {
                    long total = 0;
                    for (BodyPublisher p : list) {
                        long len = p.contentLength();
                        if (len < 0) {
                            return -1;
                        }
                        if (Long.MAX_VALUE - total < len) {
                            return -1;
                        }
                        total += len;
                    }
                    return total;
                }

                @Override
                public boolean isRepeatable() {
                    for (BodyPublisher p : list) {
                        if (!p.isRepeatable()) {
                            return false;
                        }
                    }
                    return true;
                }

                @Override
                public InputStream openStream() {
                    return new InputStream() {
                        private int index;
                        private InputStream current;
                        private boolean closed;

                        @Override
                        public int read() throws IOException {
                            byte[] b = new byte[1];
                            int n = read(b, 0, 1);
                            return n < 0 ? -1 : b[0] & 0xFF;
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            Objects.requireNonNull(b);
                            if (off < 0 || len < 0 || len > b.length - off) {
                                throw new IndexOutOfBoundsException();
                            }
                            if (len == 0) {
                                return 0;
                            }
                            if (closed) {
                                throw new IOException("Concat stream closed");
                            }
                            while (true) {
                                if (current == null) {
                                    if (index >= list.size()) {
                                        return -1;
                                    }
                                    current = list.get(index++).openStream();
                                    if (current == null) {
                                        throw new IOException("Concatenated publisher returned null stream");
                                    }
                                }
                                int n = current.read(b, off, len);
                                if (n >= 0) {
                                    return n;
                                }
                                InputStream done = current;
                                current = null;
                                done.close();
                            }
                        }

                        @Override
                        public void close() throws IOException {
                            closed = true;
                            if (current != null) {
                                InputStream old = current;
                                current = null;
                                old.close();
                            }
                        }
                    };
                }
            };
        }
    }

    /** Bounded reactive-to-InputStream adapter with demand backpressure. */
    private static final class PublisherInputStream extends InputStream {
        private static final ByteBuffer EOF = ByteBuffer.allocate(0);
        private final BlockingQueue<ByteBuffer> queue = new ArrayBlockingQueue<>(4);
        private final AtomicReference<Flow.Subscription> subscription = new AtomicReference<>();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private ByteBuffer current;

        PublisherInputStream(Flow.Publisher<? extends ByteBuffer> publisher) {
            publisher.subscribe(new Flow.Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(Flow.Subscription s) {
                    if (!subscription.compareAndSet(null, s)) {
                        s.cancel();
                        return;
                    }
                    if (closed.get()) {
                        s.cancel();
                    } else {
                        s.request(1);
                    }
                }

                @Override
                public void onNext(ByteBuffer item) {
                    if (closed.get()) {
                        return;
                    }
                    Objects.requireNonNull(item, "ByteBuffer");
                    if (!item.hasRemaining()) {
                        Flow.Subscription s = subscription.get();
                        if (s != null) {
                            s.request(1);
                        }
                        return;
                    }
                    byte[] copy = new byte[item.remaining()];
                    item.slice().get(copy);
                    enqueue(ByteBuffer.wrap(copy));
                }

                @Override
                public void onError(Throwable throwable) {
                    error.compareAndSet(null, throwable);
                    enqueue(EOF);
                }

                @Override
                public void onComplete() {
                    enqueue(EOF);
                }
            });
        }

        private void enqueue(ByteBuffer buf) {
            try {
                queue.put(buf);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                error.compareAndSet(null, new InterruptedIOException("Publisher interrupted"));
            }
        }

        @Override
        public int read() throws IOException {
            byte[] b = new byte[1];
            int n = read(b, 0, 1);
            return n < 0 ? -1 : b[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            Objects.requireNonNull(b);
            if (off < 0 || len < 0 || len > b.length - off) {
                throw new IndexOutOfBoundsException();
            }
            if (len == 0) {
                return 0;
            }
            if (closed.get()) {
                throw new IOException("Stream closed");
            }
            while (current == null || !current.hasRemaining()) {
                ByteBuffer next;
                try {
                    next = queue.take();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Interrupted reading publisher");
                }
                if (next == EOF) {
                    Throwable t = error.get();
                    if (t != null) {
                        if (t instanceof IOException) {
                            throw (IOException) t;
                        }
                        throw new IOException(t);
                    }
                    return -1;
                }
                current = next;
                Flow.Subscription s = subscription.get();
                if (s != null && !closed.get()) {
                    s.request(1);
                }
            }
            int toCopy = Math.min(len, current.remaining());
            current.get(b, off, toCopy);
            return toCopy;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                Flow.Subscription s = subscription.get();
                if (s != null) {
                    s.cancel();
                }
                queue.clear();
                queue.offer(EOF);
            }
        }
    }

    public static final class Builder {
        private URI uri;
        private String method = "GET";
        private final Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        private BodyPublisher body;
        private Duration timeout;
        private HttpClient.Version version;
        private boolean expectContinue;

        private Builder(URI uri) {
            if (uri != null) {
                uri(uri);
            }
        }

        public Builder copy() {
            Builder result = new Builder(uri);
            result.method = method;
            result.body = body;
            result.timeout = timeout;
            result.version = version;
            result.expectContinue = expectContinue;
            headers.forEach((k, v) -> result.headers.put(k, new ArrayList<>(v)));
            return result;
        }

        public Builder uri(URI value) {
            Objects.requireNonNull(value, "uri");
            String scheme = value.getScheme();
            if (!("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme)) || value.getHost() == null
                    || value.getRawUserInfo() != null || value.getRawFragment() != null
                    || value.getPort() > 65535 || value.getPort() == 0) {
                throw new IllegalArgumentException("Expected HTTP(S) URI without credentials or fragment");
            }
            this.uri = value;
            return this;
        }

        public Builder expectContinue(boolean enable) {
            this.expectContinue = enable;
            return this;
        }

        public Builder version(HttpClient.Version version) {
            this.version = Objects.requireNonNull(version, "version");
            return this;
        }

        public Builder method(String value) {
            this.method = validateMethod(value);
            return this;
        }

        public Builder method(String value, BodyPublisher publisher) {
            this.method = validateMethod(value);
            this.body = Objects.requireNonNull(publisher, "bodyPublisher");
            return this;
        }

        public Builder GET() { method = "GET"; body = null; return this; }
        public Builder HEAD() { method = "HEAD"; body = null; return this; }
        public Builder DELETE() { method = "DELETE"; body = null; return this; }
        public Builder OPTIONS() { method = "OPTIONS"; body = null; return this; }
        public Builder TRACE() { method = "TRACE"; body = null; return this; }
        public Builder POST(BodyPublisher p) { return method("POST", p); }
        public Builder PUT(BodyPublisher p) { return method("PUT", p); }
        public Builder PATCH(BodyPublisher p) { return method("PATCH", p); }

        public Builder header(String name, String value) {
            HttpHeaders.validate(name, value);
            headers.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
            return this;
        }

        public Builder setHeader(String name, String value) {
            HttpHeaders.validate(name, value);
            headers.put(name, new ArrayList<>(Collections.singletonList(value)));
            return this;
        }

        public Builder headers(String... pairs) {
            Objects.requireNonNull(pairs, "headers");
            if (pairs.length == 0 || pairs.length % 2 != 0) {
                throw new IllegalArgumentException("Expected non-empty name/value pairs");
            }
            for (int i = 0; i < pairs.length; i += 2) {
                header(pairs[i], pairs[i + 1]);
            }
            return this;
        }

        public Builder timeout(Duration value) {
            this.timeout = positive(value);
            return this;
        }

        public Builder multipart(MultipartBody multipart) {
            Objects.requireNonNull(multipart, "multipart");
            setHeader("Content-Type", multipart.contentType());
            this.body = multipart;
            return this;
        }

        public Builder body(byte[] bytes) {
            this.body = BodyPublishers.ofByteArray(bytes);
            return this;
        }

        public Builder json(String json) {
            Objects.requireNonNull(json, "json");
            setHeader("Content-Type", "application/json; charset=UTF-8");
            this.body = BodyPublishers.ofString(json);
            return this;
        }

        public Builder form(Map<String, String> values) {
            Objects.requireNonNull(values, "values");
            StringJoiner encoded = new StringJoiner("&");
            for (Map.Entry<String, String> e : values.entrySet()) {
                encoded.add(encode(Objects.requireNonNull(e.getKey(), "form key"))
                        + "=" + encode(Objects.requireNonNull(e.getValue(), "form value")));
            }
            setHeader("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8");
            this.body = BodyPublishers.ofString(encoded.toString());
            return this;
        }

        public HttpRequest build() {
            if (uri == null) {
                throw new IllegalStateException("URI required");
            }
            if ("TRACE".equalsIgnoreCase(method)) {
                if (body != null && body != BodyPublishers.EMPTY) {
                    throw new IllegalArgumentException("TRACE does not allow a body; use TRACE()");
                }
                for (String h : headers.keySet()) {
                    if ("Authorization".equalsIgnoreCase(h)
                            || "Cookie".equalsIgnoreCase(h)
                            || "Proxy-Authorization".equalsIgnoreCase(h)) {
                        throw new IllegalArgumentException("Credentials not allowed with TRACE");
                    }
                }
            }
            return new HttpRequest(this);
        }

        private static String validateMethod(String value) {
            if (value == null || !HttpHeaders.TOKEN.matcher(value).matches() || "CONNECT".equalsIgnoreCase(value)) {
                throw new IllegalArgumentException("Invalid or restricted HTTP method");
            }
            return value;
        }

        private static String encode(String value) {
            try {
                return URLEncoder.encode(value, "UTF-8");
            } catch (UnsupportedEncodingException impossible) {
                throw new AssertionError(impossible);
            }
        }
    }

    static Duration positive(Duration value) {
        Objects.requireNonNull(value, "duration");
        if (value.isNegative() || value.isZero()
                || value.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0
                || value.toMillis() == 0) {
            throw new IllegalArgumentException("Timeout must be between 1 and 2147483647 ms");
        }
        return value;
    }
}
