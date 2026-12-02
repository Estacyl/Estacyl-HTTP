package io.github.estacyl.http;

import java.io.*;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import javax.net.ssl.SSLSession;

/**
 * HTTP response modeled after Java 21 {@code java.net.http.HttpResponse}.
 * Streaming bodies ({@link InputStream}, {@link Stream}) must be closed by their caller.
 */
public final class HttpResponse<T> {
    private final int status;
    private final HttpRequest request;
    private final URI uri;
    private final HttpHeaders headers;
    private final T body;
    private final HttpClient.Version version;
    private final SSLSession sslSession;
    private final HttpResponse<T> previousResponse;

    HttpResponse(int status, URI uri, Map<String, List<String>> headers, T body) {
        this(status, null, uri, HttpHeaders.copy(headers), body, HttpClient.Version.HTTP_1_1, null, null);
    }

    HttpResponse(int status,
                 HttpRequest request,
                 URI uri,
                 HttpHeaders headers,
                 T body,
                 HttpClient.Version version,
                 SSLSession sslSession,
                 HttpResponse<T> previousResponse) {
        this.status = status;
        this.request = request;
        this.uri = uri;
        this.headers = headers == null ? HttpHeaders.EMPTY : headers;
        this.body = body;
        this.version = version == null ? HttpClient.Version.HTTP_1_1 : version;
        this.sslSession = sslSession;
        this.previousResponse = previousResponse;
    }

    public int statusCode() {
        return status;
    }

    /** Alias for {@link #statusCode()} preserved for 0.3.0 compatibility. */
    public int status() {
        return status;
    }

    /** Returns {@code true} for 2xx responses (preserved for 0.3.0 compatibility). */
    public boolean successful() {
        return status >= 200 && status < 300;
    }

    /** Returns the {@link HttpRequest} corresponding to this response. */
    public HttpRequest request() {
        return request;
    }

    /** Returns the intermediate response leading to this response (for redirects), if any. */
    public Optional<HttpResponse<T>> previousResponse() {
        return Optional.ofNullable(previousResponse);
    }

    /** Returns the final URI that produced this response. */
    public URI uri() {
        return uri;
    }

    public HttpHeaders headers() {
        return headers;
    }

    /** Convenience first-value lookup preserved for 0.3.0 compatibility. */
    public String header(String name) {
        List<String> v = headers.get(name);
        return v == null || v.isEmpty() ? null : v.get(0);
    }

    public T body() {
        return body;
    }

    /** Returns the {@link SSLSession} for HTTPS responses, if available. */
    public Optional<SSLSession> sslSession() {
        return Optional.ofNullable(sslSession);
    }

    /** Returns the actual HTTP protocol version negotiated for this response. */
    public HttpClient.Version version() {
        return version;
    }

    /** Convenience UTF-8 decoder preserved for 0.3.0 compatibility. */
    public String utf8() {
        if (body instanceof byte[]) {
            return new String((byte[]) body, StandardCharsets.UTF_8);
        }
        if (body instanceof String) {
            return (String) body;
        }
        throw new IllegalStateException("Body is not text or bytes");
    }

    @Override
    public String toString() {
        String method = request != null ? request.method() + " " : "";
        return "(" + method + uri + ") " + status;
    }

    /**
     * Initial response metadata supplied to {@link BodyHandler#apply(ResponseInfo)} before body bytes are read.
     */
    public interface ResponseInfo {
        int statusCode();

        HttpHeaders headers();

        HttpClient.Version version();
    }

    static ResponseInfo responseInfo(final int statusCode, final HttpHeaders headers, final HttpClient.Version version) {
        final HttpHeaders safeHeaders = headers == null ? HttpHeaders.EMPTY : headers;
        final HttpClient.Version safeVersion = version == null ? HttpClient.Version.HTTP_1_1 : version;
        return new ResponseInfo() {
            @Override public int statusCode() { return statusCode; }
            @Override public HttpHeaders headers() { return safeHeaders; }
            @Override public HttpClient.Version version() { return safeVersion; }
        };
    }

    /**
     * Reactive subscriber for response body chunks.
     * Mirrors Java 21 {@code java.net.http.HttpResponse.BodySubscriber}.
     */
    public interface BodySubscriber<T> extends Flow.Subscriber<List<ByteBuffer>> {
        CompletionStage<T> getBody();
    }

    /**
     * Converts an HTTP response body into type {@code T}.
     *
     * <p>Preserves the 0.3.0 single abstract method {@link #apply(byte[])} for source and binary compatibility
     * with existing callers and lambdas, while supporting full streaming Java 21 semantics via
     * {@link #apply(ResponseInfo)} and {@link #of(Function)}.
     */
    @FunctionalInterface
    public interface BodyHandler<T> {
        T apply(byte[] body) throws IOException;

        /**
         * Returns a streaming {@link BodySubscriber} for the given response metadata.
         */
        default BodySubscriber<T> apply(ResponseInfo responseInfo) {
            Objects.requireNonNull(responseInfo, "responseInfo");
            return BodySubscribers.fromByteArrayHandler(this);
        }

        /**
         * Creates a {@link BodyHandler} backed by a Java 21-style {@code ResponseInfo -> BodySubscriber} factory.
         */
        static <T> BodyHandler<T> of(Function<ResponseInfo, BodySubscriber<T>> factory) {
            Objects.requireNonNull(factory, "factory");
            return new ReactiveBodyHandler<>(factory);
        }
    }

    /** Package-private extension kept for 0.3.0 CoreChecks compatibility. */
    interface StreamHandler<T> extends BodyHandler<T> {
        T read(InputStream in) throws IOException;

        @Override
        default T apply(byte[] bytes) throws IOException {
            return read(new ByteArrayInputStream(bytes));
        }

        default boolean transfersOwnership() {
            return false;
        }
    }

    private static final class ReactiveBodyHandler<T> implements BodyHandler<T> {
        private final Function<ResponseInfo, BodySubscriber<T>> factory;

        ReactiveBodyHandler(Function<ResponseInfo, BodySubscriber<T>> factory) {
            this.factory = Objects.requireNonNull(factory, "factory");
        }

        @Override
        public BodySubscriber<T> apply(ResponseInfo responseInfo) {
            return Objects.requireNonNull(factory.apply(Objects.requireNonNull(responseInfo, "responseInfo")),
                    "BodyHandler returned null BodySubscriber");
        }

        @Override
        public T apply(byte[] body) throws IOException {
            Objects.requireNonNull(body, "body");
            BodySubscriber<T> sub = apply(responseInfo(200, HttpHeaders.EMPTY, HttpClient.Version.HTTP_1_1));
            return feedSynchronously(sub, body);
        }
    }

    static <T> T feedSynchronously(BodySubscriber<T> subscriber, byte[] bytes) throws IOException {
        final AtomicBoolean cancelled = new AtomicBoolean();
        final AtomicBoolean delivered = new AtomicBoolean();
        subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                if (n <= 0) {
                    cancelled.set(true);
                    subscriber.onError(new IllegalArgumentException("Non-positive request: " + n));
                    return;
                }
                if (!cancelled.get() && delivered.compareAndSet(false, true)) {
                    if (bytes.length > 0) {
                        subscriber.onNext(Collections.singletonList(ByteBuffer.wrap(bytes)));
                    }
                    if (!cancelled.get()) {
                        subscriber.onComplete();
                    }
                }
            }

            @Override
            public void cancel() {
                cancelled.set(true);
            }
        });
        try {
            return subscriber.getBody().toCompletableFuture().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted waiting for body");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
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
     * Implementations of {@link BodyHandler} mirroring Java 21 {@code HttpResponse.BodyHandlers}.
     */
    public static final class BodyHandlers {
        private BodyHandlers() {}

        public static <T> BodyHandler<T> from(Function<ResponseInfo, BodySubscriber<T>> factory) {
            return BodyHandler.of(factory);
        }

        public static BodyHandler<byte[]> ofByteArray() {
            return BodyHandler.of(info -> BodySubscribers.ofByteArray());
        }

        public static BodyHandler<String> ofString() {
            return BodyHandler.of(info -> BodySubscribers.ofString(charsetFrom(info.headers())));
        }

        public static BodyHandler<String> ofString(Charset charset) {
            Objects.requireNonNull(charset, "charset");
            return BodyHandler.of(info -> BodySubscribers.ofString(charset));
        }

        /**
         * Streams to a temporary file and atomically replaces {@code file} only after a successful download.
         */
        public static BodyHandler<Path> ofFile(Path file) {
            Objects.requireNonNull(file, "file");
            return new AtomicFileHandler(file);
        }

        /**
         * Streams incrementally to {@code file} using the specified {@link OpenOption}s.
         */
        public static BodyHandler<Path> ofFile(Path file, OpenOption... openOptions) {
            Objects.requireNonNull(file, "file");
            OpenOption[] options = validateWriteOptions(openOptions);
            return BodyHandler.of(info -> BodySubscribers.ofFile(file, options));
        }

        /**
         * Streams incrementally into {@code directory} using a validated filename from the
         * {@code Content-Disposition} response header. Rejects path traversal attempts.
         */
        public static BodyHandler<Path> ofFileDownload(Path directory, OpenOption... openOptions) {
            Objects.requireNonNull(directory, "directory");
            if (!Files.isDirectory(directory)) {
                throw new IllegalArgumentException("Not an existing directory: " + directory);
            }
            OpenOption[] options = validateWriteOptions(openOptions);
            Path normalizedDir = directory.toAbsolutePath().normalize();
            return BodyHandler.of(info -> {
                String disposition = info.headers().firstValue("Content-Disposition")
                        .orElseThrow(() -> new UncheckedIOException(
                                new IOException("Missing Content-Disposition header")));
                String filename = extractSafeFilename(disposition);
                Path target = normalizedDir.resolve(filename).normalize();
                if (!normalizedDir.equals(target.getParent())) {
                    throw new UncheckedIOException(new IOException("Unsafe download filename: " + filename));
                }
                return BodySubscribers.ofFile(target, options);
            });
        }

        /**
         * Returns immediately after response headers arrive; caller must consume or close the stream.
         */
        public static BodyHandler<InputStream> ofInputStream() {
            return new InputStreamHandler();
        }

        /**
         * Returns a lazy {@link Stream} of lines decoded using the response charset (default UTF-8).
         * Callers should close the returned stream when done.
         */
        public static BodyHandler<Stream<String>> ofLines() {
            return BodyHandler.of(info -> BodySubscribers.ofLines(charsetFrom(info.headers())));
        }

        public static BodyHandler<Void> ofByteArrayConsumer(Consumer<Optional<byte[]>> consumer) {
            Objects.requireNonNull(consumer, "consumer");
            return BodyHandler.of(info -> BodySubscribers.ofByteArrayConsumer(consumer));
        }

        public static BodyHandler<Flow.Publisher<List<ByteBuffer>>> ofPublisher() {
            return BodyHandler.of(info -> BodySubscribers.ofPublisher());
        }

        public static BodyHandler<Void> fromSubscriber(Flow.Subscriber<? super List<ByteBuffer>> subscriber) {
            Objects.requireNonNull(subscriber, "subscriber");
            return BodyHandler.of(info -> BodySubscribers.fromSubscriber(subscriber));
        }

        public static <S extends Flow.Subscriber<? super List<ByteBuffer>>, T> BodyHandler<T> fromSubscriber(
                S subscriber, Function<? super S, ? extends T> finisher) {
            Objects.requireNonNull(subscriber, "subscriber");
            Objects.requireNonNull(finisher, "finisher");
            return BodyHandler.of(info -> BodySubscribers.fromSubscriber(subscriber, finisher));
        }

        public static BodyHandler<Void> fromLineSubscriber(Flow.Subscriber<? super String> subscriber) {
            Objects.requireNonNull(subscriber, "subscriber");
            return BodyHandler.of(info -> BodySubscribers.fromLineSubscriber(
                    subscriber, s -> null, charsetFrom(info.headers()), null));
        }

        public static <S extends Flow.Subscriber<? super String>, T> BodyHandler<T> fromLineSubscriber(
                S subscriber, Function<? super S, ? extends T> finisher, String lineSeparator) {
            Objects.requireNonNull(subscriber, "subscriber");
            Objects.requireNonNull(finisher, "finisher");
            if (lineSeparator != null && lineSeparator.isEmpty()) {
                throw new IllegalArgumentException("lineSeparator must not be empty");
            }
            return BodyHandler.of(info -> BodySubscribers.fromLineSubscriber(
                    subscriber, finisher, charsetFrom(info.headers()), lineSeparator));
        }

        public static <U> BodyHandler<U> replacing(U value) {
            return BodyHandler.of(info -> BodySubscribers.replacing(value));
        }

        public static BodyHandler<Void> discarding() {
            return BodyHandler.of(info -> BodySubscribers.discarding());
        }

        public static <T> BodyHandler<T> buffering(BodyHandler<T> downstreamHandler, int bufferSize) {
            Objects.requireNonNull(downstreamHandler, "downstreamHandler");
            if (bufferSize <= 0) {
                throw new IllegalArgumentException("bufferSize must be positive");
            }
            return BodyHandler.of(info -> BodySubscribers.buffering(downstreamHandler.apply(info), bufferSize));
        }

        private static final class AtomicFileHandler implements StreamHandler<Path> {
            private final Path file;

            AtomicFileHandler(Path file) {
                this.file = file;
            }

            @Override
            public Path read(InputStream in) throws IOException {
                Path target = file.toAbsolutePath();
                Path parent = target.getParent();
                if (parent == null) {
                    throw new IOException("File has no parent directory: " + file);
                }
                Path tmp = Files.createTempFile(parent, "estacyl-", ".part");
                try {
                    Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
                    moveAtomically(tmp, target);
                    return file;
                } finally {
                    Files.deleteIfExists(tmp);
                }
            }

            @Override
            public BodySubscriber<Path> apply(ResponseInfo responseInfo) {
                Objects.requireNonNull(responseInfo, "responseInfo");
                return BodySubscribers.ofFileAtomic(file);
            }
        }

        private static final class InputStreamHandler implements StreamHandler<InputStream> {
            @Override
            public InputStream read(InputStream in) {
                return in;
            }

            @Override
            public boolean transfersOwnership() {
                return true;
            }

            @Override
            public BodySubscriber<InputStream> apply(ResponseInfo responseInfo) {
                Objects.requireNonNull(responseInfo, "responseInfo");
                return BodySubscribers.ofInputStream();
            }
        }
    }

    /**
     * Implementations of {@link BodySubscriber} mirroring Java 21 {@code HttpResponse.BodySubscribers}.
     */
    public static final class BodySubscribers {
        private BodySubscribers() {}

        static <T> BodySubscriber<T> fromByteArrayHandler(BodyHandler<T> handler) {
            return new MappingSubscriber<>(ofByteArray(), bytes -> {
                try {
                    return handler.apply(bytes);
                } catch (IOException e) {
                    throw new CompletionException(e);
                }
            });
        }

        public static BodySubscriber<byte[]> ofByteArray() {
            return new ByteArraySubscriber();
        }

        public static BodySubscriber<String> ofString(Charset charset) {
            Objects.requireNonNull(charset, "charset");
            return mapping(ofByteArray(), bytes -> new String(bytes, charset));
        }

        public static BodySubscriber<Path> ofFile(Path file) {
            Objects.requireNonNull(file, "file");
            return ofFileAtomic(file);
        }

        public static BodySubscriber<Path> ofFile(Path file, OpenOption... openOptions) {
            Objects.requireNonNull(file, "file");
            OpenOption[] options = validateWriteOptions(openOptions);
            return new FileChannelSubscriber(file, options, false);
        }

        static BodySubscriber<Path> ofFileAtomic(Path file) {
            return new FileChannelSubscriber(file, new OpenOption[]{
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING
            }, true);
        }

        public static BodySubscriber<InputStream> ofInputStream() {
            return new InputStreamSubscriber();
        }

        public static BodySubscriber<Stream<String>> ofLines(Charset charset) {
            Objects.requireNonNull(charset, "charset");
            return mapping(ofInputStream(), in -> {
                BufferedReader reader = new BufferedReader(new InputStreamReader(in, charset));
                return reader.lines().onClose(() -> {
                    try {
                        reader.close();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
            });
        }

        public static BodySubscriber<Void> ofByteArrayConsumer(Consumer<Optional<byte[]>> consumer) {
            Objects.requireNonNull(consumer, "consumer");
            return new ByteArrayConsumerSubscriber(consumer);
        }

        public static BodySubscriber<Flow.Publisher<List<ByteBuffer>>> ofPublisher() {
            return new PublishingSubscriber();
        }

        public static BodySubscriber<Void> fromSubscriber(Flow.Subscriber<? super List<ByteBuffer>> subscriber) {
            return fromSubscriber(subscriber, s -> null);
        }

        public static <S extends Flow.Subscriber<? super List<ByteBuffer>>, T> BodySubscriber<T> fromSubscriber(
                S subscriber, Function<? super S, ? extends T> finisher) {
            Objects.requireNonNull(subscriber, "subscriber");
            Objects.requireNonNull(finisher, "finisher");
            return new SubscriberAdapter<>(subscriber, finisher);
        }

        public static BodySubscriber<Void> fromLineSubscriber(Flow.Subscriber<? super String> subscriber) {
            return fromLineSubscriber(subscriber, s -> null, StandardCharsets.UTF_8, null);
        }

        public static <S extends Flow.Subscriber<? super String>, T> BodySubscriber<T> fromLineSubscriber(
                S subscriber, Function<? super S, ? extends T> finisher, Charset charset, String lineSeparator) {
            Objects.requireNonNull(subscriber, "subscriber");
            Objects.requireNonNull(finisher, "finisher");
            Objects.requireNonNull(charset, "charset");
            if (lineSeparator != null && lineSeparator.isEmpty()) {
                throw new IllegalArgumentException("lineSeparator must not be empty");
            }
            return new LineSubscriberAdapter<>(subscriber, finisher, charset, lineSeparator);
        }

        public static <U> BodySubscriber<U> replacing(U value) {
            return new DiscardingSubscriber<>(value);
        }

        public static BodySubscriber<Void> discarding() {
            return new DiscardingSubscriber<>(null);
        }

        public static <T> BodySubscriber<T> buffering(BodySubscriber<T> downstream, int bufferSize) {
            Objects.requireNonNull(downstream, "downstream");
            if (bufferSize <= 0) {
                throw new IllegalArgumentException("bufferSize must be positive");
            }
            return new BufferingSubscriber<>(downstream, bufferSize);
        }

        public static <T, U> BodySubscriber<U> mapping(BodySubscriber<T> upstream, Function<? super T, ? extends U> mapper) {
            Objects.requireNonNull(upstream, "upstream");
            Objects.requireNonNull(mapper, "mapper");
            return new MappingSubscriber<>(upstream, mapper);
        }

        private static final class ByteArraySubscriber implements BodySubscriber<byte[]> {
            private final CompletableFuture<byte[]> result = new CompletableFuture<>();
            private final ByteArrayOutputStream out = new ByteArrayOutputStream();
            private Flow.Subscription subscription;

            @Override
            public void onSubscribe(Flow.Subscription s) {
                if (this.subscription != null) {
                    s.cancel();
                    return;
                }
                this.subscription = s;
                s.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                if (result.isDone()) {
                    return;
                }
                for (ByteBuffer buf : items) {
                    int rem = buf.remaining();
                    if (rem == 0) {
                        continue;
                    }
                    if (buf.hasArray()) {
                        out.write(buf.array(), buf.arrayOffset() + buf.position(), rem);
                        buf.position(buf.limit());
                    } else {
                        byte[] tmp = new byte[rem];
                        buf.get(tmp);
                        out.write(tmp, 0, tmp.length);
                    }
                }
            }

            @Override
            public void onError(Throwable throwable) {
                result.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                result.complete(out.toByteArray());
            }

            @Override
            public CompletionStage<byte[]> getBody() {
                return result;
            }
        }

        private static final class FileChannelSubscriber implements BodySubscriber<Path> {
            private final Path file;
            private final OpenOption[] options;
            private final boolean atomic;
            private final CompletableFuture<Path> result = new CompletableFuture<>();
            private Flow.Subscription subscription;
            private FileChannel channel;
            private Path tempFile;

            FileChannelSubscriber(Path file, OpenOption[] options, boolean atomic) {
                this.file = file;
                this.options = options;
                this.atomic = atomic;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                if (this.subscription != null) {
                    s.cancel();
                    return;
                }
                this.subscription = s;
                try {
                    if (atomic) {
                        Path target = file.toAbsolutePath();
                        Path parent = target.getParent();
                        if (parent == null) {
                            throw new IOException("File has no parent directory: " + file);
                        }
                        tempFile = Files.createTempFile(parent, "estacyl-", ".part");
                        channel = FileChannel.open(tempFile, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
                    } else {
                        channel = FileChannel.open(file, options);
                    }
                    s.request(1);
                } catch (Throwable t) {
                    cleanupOnFailure();
                    s.cancel();
                    result.completeExceptionally(t);
                }
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                if (result.isDone()) {
                    return;
                }
                try {
                    for (ByteBuffer buf : items) {
                        while (buf.hasRemaining()) {
                            channel.write(buf);
                        }
                    }
                    subscription.request(1);
                } catch (Throwable t) {
                    cleanupOnFailure();
                    subscription.cancel();
                    result.completeExceptionally(t);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                cleanupOnFailure();
                result.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                if (result.isDone()) {
                    return;
                }
                try {
                    if (channel != null) {
                        channel.close();
                        channel = null;
                    }
                    if (atomic && tempFile != null) {
                        moveAtomically(tempFile, file.toAbsolutePath());
                        tempFile = null;
                    }
                    result.complete(file);
                } catch (Throwable t) {
                    cleanupOnFailure();
                    result.completeExceptionally(t);
                }
            }

            private void cleanupOnFailure() {
                if (channel != null) {
                    try {
                        channel.close();
                    } catch (IOException ignored) {
                    }
                    channel = null;
                }
                if (tempFile != null) {
                    try {
                        Files.deleteIfExists(tempFile);
                    } catch (IOException ignored) {
                    }
                    tempFile = null;
                }
            }

            @Override
            public CompletionStage<Path> getBody() {
                return result;
            }
        }

        private static final class InputStreamSubscriber extends InputStream implements BodySubscriber<InputStream> {
            private static final int QUEUE_CAPACITY = 4;
            private static final List<ByteBuffer> EOF_MARKER = Collections.emptyList();
            private final CompletableFuture<InputStream> result = new CompletableFuture<>();
            private final BlockingQueue<Object> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY + 2);
            private final AtomicReference<Flow.Subscription> subscription = new AtomicReference<>();
            private final AtomicBoolean closed = new AtomicBoolean();
            private final AtomicBoolean demandRequested = new AtomicBoolean();
            private Iterator<ByteBuffer> currentBatch;
            private ByteBuffer currentBuffer;
            private boolean eof;

            @Override
            public void onSubscribe(Flow.Subscription s) {
                if (!subscription.compareAndSet(null, s)) {
                    s.cancel();
                    return;
                }
                if (closed.get()) {
                    s.cancel();
                } else {
                    result.complete(this);
                }
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                if (closed.get()) {
                    return;
                }
                List<ByteBuffer> nonEmpty = new ArrayList<>(items.size());
                for (ByteBuffer buf : items) {
                    if (buf.hasRemaining()) {
                        nonEmpty.add(buf);
                    }
                }
                if (nonEmpty.isEmpty()) {
                    Flow.Subscription s = subscription.get();
                    if (s != null && !closed.get()) {
                        s.request(1);
                    }
                    return;
                }
                try {
                    queue.put(nonEmpty);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    close();
                }
            }

            @Override
            public void onError(Throwable throwable) {
                result.completeExceptionally(throwable);
                enqueueTerminal(throwable);
            }

            @Override
            public void onComplete() {
                enqueueTerminal(EOF_MARKER);
            }

            private void enqueueTerminal(Object marker) {
                if (!queue.offer(marker)) {
                    queue.clear();
                    queue.offer(marker);
                }
            }

            @Override
            public CompletionStage<InputStream> getBody() {
                return result;
            }

            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                int n = read(one, 0, 1);
                return n < 0 ? -1 : one[0] & 0xFF;
            }

            @Override
            @SuppressWarnings("unchecked")
            public int read(byte[] b, int off, int len) throws IOException {
                Objects.requireNonNull(b);
                if (off < 0 || len < 0 || len > b.length - off) {
                    throw new IndexOutOfBoundsException();
                }
                if (len == 0) {
                    return 0;
                }
                if (eof) {
                    return -1;
                }
                if (closed.get()) {
                    throw new IOException("Response stream closed");
                }
                while (currentBuffer == null || !currentBuffer.hasRemaining()) {
                    if (currentBatch != null && currentBatch.hasNext()) {
                        currentBuffer = currentBatch.next();
                        continue;
                    }
                    currentBatch = null;
                    currentBuffer = null;
                    if (queue.isEmpty()) {
                        Flow.Subscription s = subscription.get();
                        if (s != null && demandRequested.compareAndSet(false, true)) {
                            s.request(1);
                        }
                    }
                    Object item;
                    try {
                        item = queue.take();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        close();
                        throw new InterruptedIOException("Interrupted reading response stream");
                    }
                    demandRequested.set(false);
                    if (item == EOF_MARKER) {
                        eof = true;
                        closed.set(true);
                        return -1;
                    }
                    if (item instanceof Throwable) {
                        eof = true;
                        closed.set(true);
                        Throwable t = (Throwable) item;
                        if (t instanceof IOException) {
                            throw (IOException) t;
                        }
                        throw new IOException(t);
                    }
                    currentBatch = ((List<ByteBuffer>) item).iterator();
                }
                int toCopy = Math.min(len, currentBuffer.remaining());
                currentBuffer.get(b, off, toCopy);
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
                    queue.offer(EOF_MARKER);
                }
            }
        }

        private static final class ByteArrayConsumerSubscriber implements BodySubscriber<Void> {
            private final Consumer<Optional<byte[]>> consumer;
            private final CompletableFuture<Void> result = new CompletableFuture<>();
            private Flow.Subscription subscription;

            ByteArrayConsumerSubscriber(Consumer<Optional<byte[]>> consumer) {
                this.consumer = consumer;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                if (this.subscription != null) {
                    s.cancel();
                    return;
                }
                this.subscription = s;
                s.request(1);
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                if (result.isDone()) {
                    return;
                }
                try {
                    for (ByteBuffer buf : items) {
                        int rem = buf.remaining();
                        if (rem > 0) {
                            byte[] bytes = new byte[rem];
                            buf.get(bytes);
                            consumer.accept(Optional.of(bytes));
                        }
                    }
                    subscription.request(1);
                } catch (Throwable t) {
                    subscription.cancel();
                    result.completeExceptionally(t);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                result.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                if (result.isDone()) {
                    return;
                }
                try {
                    consumer.accept(Optional.empty());
                    result.complete(null);
                } catch (Throwable t) {
                    result.completeExceptionally(t);
                }
            }

            @Override
            public CompletionStage<Void> getBody() {
                return result;
            }
        }

        private static final class PublishingSubscriber implements BodySubscriber<Flow.Publisher<List<ByteBuffer>>> {
            private final CompletableFuture<Flow.Publisher<List<ByteBuffer>>> result = new CompletableFuture<>();
            private final AtomicReference<Flow.Subscriber<? super List<ByteBuffer>>> downstream = new AtomicReference<>();
            private final AtomicBoolean subscribed = new AtomicBoolean();
            private volatile Flow.Subscription upstream;
            private volatile Throwable earlyError;
            private volatile boolean earlyComplete;

            @Override
            public void onSubscribe(Flow.Subscription s) {
                if (this.upstream != null) {
                    s.cancel();
                    return;
                }
                this.upstream = s;
                result.complete(sub -> {
                    Objects.requireNonNull(sub, "subscriber");
                    if (!subscribed.compareAndSet(false, true)) {
                        sub.onSubscribe(new Flow.Subscription() {
                            @Override public void request(long n) {}
                            @Override public void cancel() {}
                        });
                        sub.onError(new IllegalStateException("Body publisher already subscribed"));
                        return;
                    }
                    downstream.set(sub);
                    sub.onSubscribe(upstream);
                    Throwable err = earlyError;
                    if (err != null) {
                        sub.onError(err);
                    } else if (earlyComplete) {
                        sub.onComplete();
                    }
                });
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                Flow.Subscriber<? super List<ByteBuffer>> sub = downstream.get();
                if (sub != null) {
                    sub.onNext(items);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                earlyError = throwable;
                Flow.Subscriber<? super List<ByteBuffer>> sub = downstream.get();
                if (sub != null) {
                    sub.onError(throwable);
                } else {
                    result.completeExceptionally(throwable);
                }
            }

            @Override
            public void onComplete() {
                earlyComplete = true;
                Flow.Subscriber<? super List<ByteBuffer>> sub = downstream.get();
                if (sub != null) {
                    sub.onComplete();
                }
            }

            @Override
            public CompletionStage<Flow.Publisher<List<ByteBuffer>>> getBody() {
                return result;
            }
        }

        private static final class SubscriberAdapter<S extends Flow.Subscriber<? super List<ByteBuffer>>, T>
                implements BodySubscriber<T> {
            private final S subscriber;
            private final Function<? super S, ? extends T> finisher;
            private final CompletableFuture<T> result = new CompletableFuture<>();
            private final AtomicBoolean completed = new AtomicBoolean();

            SubscriberAdapter(S subscriber, Function<? super S, ? extends T> finisher) {
                this.subscriber = subscriber;
                this.finisher = finisher;
            }

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                try {
                    subscriber.onSubscribe(subscription);
                } catch (Throwable t) {
                    subscription.cancel();
                    onError(t);
                }
            }

            @Override
            public void onNext(List<ByteBuffer> item) {
                if (completed.get()) {
                    return;
                }
                try {
                    subscriber.onNext(item);
                } catch (Throwable t) {
                    onError(t);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                if (completed.compareAndSet(false, true)) {
                    try {
                        subscriber.onError(throwable);
                    } finally {
                        result.completeExceptionally(throwable);
                    }
                }
            }

            @Override
            public void onComplete() {
                if (completed.compareAndSet(false, true)) {
                    try {
                        subscriber.onComplete();
                        result.complete(finisher.apply(subscriber));
                    } catch (Throwable t) {
                        result.completeExceptionally(t);
                    }
                }
            }

            @Override
            public CompletionStage<T> getBody() {
                return result;
            }
        }

        private static final class LineSubscriberAdapter<S extends Flow.Subscriber<? super String>, T>
                implements BodySubscriber<T> {
            private final S subscriber;
            private final Function<? super S, ? extends T> finisher;
            private final CharsetDecoder decoder;
            private final String lineSeparator;
            private final CompletableFuture<T> result = new CompletableFuture<>();
            private final StringBuilder pendingText = new StringBuilder();
            private final Deque<String> readyLines = new ArrayDeque<>();
            private final AtomicBoolean done = new AtomicBoolean();
            private final AtomicBoolean cancelled = new AtomicBoolean();
            private ByteBuffer leftoverBytes = ByteBuffer.allocate(0);
            private Flow.Subscription upstream;
            private long downstreamDemand;
            private boolean upstreamCompleted;
            private Throwable upstreamError;
            private boolean pendingUpstreamRequest;

            LineSubscriberAdapter(S subscriber, Function<? super S, ? extends T> finisher,
                                  Charset charset, String lineSeparator) {
                this.subscriber = subscriber;
                this.finisher = finisher;
                this.decoder = charset.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPLACE)
                        .onUnmappableCharacter(CodingErrorAction.REPLACE);
                this.lineSeparator = lineSeparator;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                this.upstream = s;
                subscriber.onSubscribe(new Flow.Subscription() {
                    @Override
                    public void request(long n) {
                        if (n <= 0) {
                            cancel();
                            fail(new IllegalArgumentException("Non-positive request: " + n));
                            return;
                        }
                        synchronized (LineSubscriberAdapter.this) {
                            downstreamDemand = (downstreamDemand == Long.MAX_VALUE
                                    || n > Long.MAX_VALUE - downstreamDemand)
                                    ? Long.MAX_VALUE : downstreamDemand + n;
                        }
                        drain();
                    }

                    @Override
                    public void cancel() {
                        if (cancelled.compareAndSet(false, true)) {
                            upstream.cancel();
                        }
                    }
                });
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                if (cancelled.get() || done.get()) {
                    return;
                }
                synchronized (this) {
                    pendingUpstreamRequest = false;
                    for (ByteBuffer buf : items) {
                        decodeBuffer(buf, false);
                    }
                    extractLines(false);
                }
                drain();
            }

            @Override
            public void onError(Throwable throwable) {
                synchronized (this) {
                    upstreamError = throwable;
                }
                fail(throwable);
            }

            @Override
            public void onComplete() {
                synchronized (this) {
                    upstreamCompleted = true;
                    decodeBuffer(ByteBuffer.allocate(0), true);
                    extractLines(true);
                }
                drain();
            }

            private void decodeBuffer(ByteBuffer incoming, boolean endOfInput) {
                ByteBuffer src;
                if (leftoverBytes.hasRemaining()) {
                    ByteBuffer combined = ByteBuffer.allocate(leftoverBytes.remaining() + incoming.remaining());
                    combined.put(leftoverBytes);
                    combined.put(incoming);
                    combined.flip();
                    src = combined;
                } else {
                    src = incoming;
                }
                CharBuffer out = CharBuffer.allocate(Math.max(64, src.remaining() + 16));
                while (true) {
                    CoderResult cr = decoder.decode(src, out, endOfInput);
                    out.flip();
                    pendingText.append(out);
                    out.clear();
                    if (cr.isOverflow()) {
                        continue;
                    }
                    break;
                }
                if (endOfInput) {
                    while (true) {
                        CoderResult cr = decoder.flush(out);
                        out.flip();
                        pendingText.append(out);
                        out.clear();
                        if (!cr.isOverflow()) {
                            break;
                        }
                    }
                    leftoverBytes = ByteBuffer.allocate(0);
                } else if (src.hasRemaining()) {
                    byte[] rem = new byte[src.remaining()];
                    src.get(rem);
                    leftoverBytes = ByteBuffer.wrap(rem);
                } else {
                    leftoverBytes = ByteBuffer.allocate(0);
                }
            }

            private void extractLines(boolean eof) {
                if (lineSeparator != null) {
                    int idx;
                    while ((idx = pendingText.indexOf(lineSeparator)) >= 0) {
                        readyLines.addLast(pendingText.substring(0, idx));
                        pendingText.delete(0, idx + lineSeparator.length());
                    }
                } else {
                    int i = 0;
                    int start = 0;
                    while (i < pendingText.length()) {
                        char c = pendingText.charAt(i);
                        if (c == '\n') {
                            readyLines.addLast(pendingText.substring(start, i));
                            start = i + 1;
                            i++;
                        } else if (c == '\r') {
                            if (i + 1 < pendingText.length()) {
                                readyLines.addLast(pendingText.substring(start, i));
                                if (pendingText.charAt(i + 1) == '\n') {
                                    i += 2;
                                } else {
                                    i++;
                                }
                                start = i;
                            } else if (eof) {
                                readyLines.addLast(pendingText.substring(start, i));
                                start = i + 1;
                                i++;
                            } else {
                                break; // wait for possible '\n'
                            }
                        } else {
                            i++;
                        }
                    }
                    if (start > 0) {
                        pendingText.delete(0, start);
                    }
                }
                if (eof && pendingText.length() > 0) {
                    readyLines.addLast(pendingText.toString());
                    pendingText.setLength(0);
                }
            }

            private void drain() {
                while (!cancelled.get() && !done.get()) {
                    String nextLine = null;
                    boolean completeNow = false;
                    boolean needMoreFromUpstream = false;
                    synchronized (this) {
                        if (upstreamError != null) {
                            break;
                        }
                        if (downstreamDemand > 0 && !readyLines.isEmpty()) {
                            nextLine = readyLines.pollFirst();
                            if (downstreamDemand != Long.MAX_VALUE) {
                                downstreamDemand--;
                            }
                        } else if (upstreamCompleted && readyLines.isEmpty()) {
                            completeNow = true;
                        } else if (downstreamDemand > 0 && !upstreamCompleted && !pendingUpstreamRequest) {
                            pendingUpstreamRequest = true;
                            needMoreFromUpstream = true;
                        } else {
                            return;
                        }
                    }
                    if (nextLine != null) {
                        try {
                            subscriber.onNext(nextLine);
                        } catch (Throwable t) {
                            cancelled.set(true);
                            upstream.cancel();
                            fail(t);
                            return;
                        }
                    } else if (completeNow) {
                        if (done.compareAndSet(false, true)) {
                            try {
                                subscriber.onComplete();
                                result.complete(finisher.apply(subscriber));
                            } catch (Throwable t) {
                                result.completeExceptionally(t);
                            }
                        }
                        return;
                    } else if (needMoreFromUpstream) {
                        upstream.request(1);
                        return;
                    }
                }
            }

            private void fail(Throwable t) {
                if (done.compareAndSet(false, true)) {
                    try {
                        subscriber.onError(t);
                    } finally {
                        result.completeExceptionally(t);
                    }
                }
            }

            @Override
            public CompletionStage<T> getBody() {
                return result;
            }
        }

        private static final class DiscardingSubscriber<U> implements BodySubscriber<U> {
            private final U value;
            private final CompletableFuture<U> result = new CompletableFuture<>();

            DiscardingSubscriber(U value) {
                this.value = value;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                s.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                // intentionally discarded
            }

            @Override
            public void onError(Throwable throwable) {
                result.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                result.complete(value);
            }

            @Override
            public CompletionStage<U> getBody() {
                return result;
            }
        }

        private static final class BufferingSubscriber<T> implements BodySubscriber<T> {
            private final BodySubscriber<T> downstream;
            private final int bufferSize;
            private final ByteArrayOutputStream acc = new ByteArrayOutputStream();
            private Flow.Subscription upstream;

            BufferingSubscriber(BodySubscriber<T> downstream, int bufferSize) {
                this.downstream = downstream;
                this.bufferSize = bufferSize;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                this.upstream = s;
                downstream.onSubscribe(s);
            }

            @Override
            public void onNext(List<ByteBuffer> items) {
                for (ByteBuffer buf : items) {
                    int rem = buf.remaining();
                    if (rem == 0) {
                        continue;
                    }
                    byte[] tmp = new byte[rem];
                    buf.get(tmp);
                    acc.write(tmp, 0, tmp.length);
                }
                if (acc.size() >= bufferSize) {
                    byte[] all = acc.toByteArray();
                    acc.reset();
                    int offset = 0;
                    List<ByteBuffer> chunks = new ArrayList<>();
                    while (offset + bufferSize <= all.length) {
                        chunks.add(ByteBuffer.wrap(Arrays.copyOfRange(all, offset, offset + bufferSize)));
                        offset += bufferSize;
                    }
                    if (offset < all.length) {
                        acc.write(all, offset, all.length - offset);
                    }
                    downstream.onNext(chunks);
                } else {
                    upstream.request(1);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                downstream.onError(throwable);
            }

            @Override
            public void onComplete() {
                if (acc.size() > 0) {
                    downstream.onNext(Collections.singletonList(ByteBuffer.wrap(acc.toByteArray())));
                    acc.reset();
                }
                downstream.onComplete();
            }

            @Override
            public CompletionStage<T> getBody() {
                return downstream.getBody();
            }
        }

        private static final class MappingSubscriber<T, U> implements BodySubscriber<U> {
            private final BodySubscriber<T> upstream;
            private final Function<? super T, ? extends U> mapper;
            private volatile CompletionStage<U> mapped;

            MappingSubscriber(BodySubscriber<T> upstream, Function<? super T, ? extends U> mapper) {
                this.upstream = upstream;
                this.mapper = mapper;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                upstream.onSubscribe(s);
            }

            @Override
            public void onNext(List<ByteBuffer> item) {
                upstream.onNext(item);
            }

            @Override
            public void onError(Throwable throwable) {
                upstream.onError(throwable);
            }

            @Override
            public void onComplete() {
                upstream.onComplete();
            }

            @Override
            public CompletionStage<U> getBody() {
                CompletionStage<U> stage = mapped;
                if (stage == null) {
                    stage = upstream.getBody().thenApply(mapper);
                    mapped = stage;
                }
                return stage;
            }
        }
    }

    static Charset charsetFrom(HttpHeaders headers) {
        Optional<String> ct = headers.firstValue("Content-Type");
        if (!ct.isPresent()) {
            return StandardCharsets.UTF_8;
        }
        String value = ct.get();
        String[] parts = value.split(";");
        for (int i = 1; i < parts.length; i++) {
            String part = parts[i].trim();
            int eq = part.indexOf('=');
            if (eq > 0 && "charset".equalsIgnoreCase(part.substring(0, eq).trim())) {
                String cs = part.substring(eq + 1).trim();
                if (cs.length() >= 2 && cs.startsWith("\"") && cs.endsWith("\"")) {
                    cs = cs.substring(1, cs.length() - 1).trim();
                }
                try {
                    return Charset.forName(cs);
                } catch (IllegalCharsetNameException | UnsupportedCharsetException ignored) {
                    return StandardCharsets.UTF_8;
                }
            }
        }
        return StandardCharsets.UTF_8;
    }

    private static OpenOption[] validateWriteOptions(OpenOption... openOptions) {
        Objects.requireNonNull(openOptions, "openOptions");
        if (openOptions.length == 0) {
            return new OpenOption[]{StandardOpenOption.CREATE, StandardOpenOption.WRITE};
        }
        List<OpenOption> list = new ArrayList<>(openOptions.length + 1);
        boolean hasWrite = false;
        for (OpenOption opt : openOptions) {
            Objects.requireNonNull(opt, "openOption");
            if (opt == StandardOpenOption.READ) {
                throw new IllegalArgumentException("READ open option not allowed for file download");
            }
            if (opt == StandardOpenOption.WRITE) {
                hasWrite = true;
            }
            list.add(opt);
        }
        if (!hasWrite) {
            list.add(StandardOpenOption.WRITE);
        }
        return list.toArray(new OpenOption[0]);
    }

    private static String extractSafeFilename(String disposition) {
        String filename = null;
        String[] parts = disposition.split(";");
        for (int i = 1; i < parts.length; i++) {
            String part = parts[i].trim();
            int eq = part.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String key = part.substring(0, eq).trim().toLowerCase(Locale.ROOT);
            String val = part.substring(eq + 1).trim();
            if ("filename*".equals(key)) {
                int q1 = val.indexOf('\'');
                int q2 = q1 >= 0 ? val.indexOf('\'', q1 + 1) : -1;
                if (q2 >= 0) {
                    String charsetName = val.substring(0, q1).trim();
                    String encoded = val.substring(q2 + 1).trim();
                    try {
                        filename = URLDecoder.decode(encoded, charsetName.isEmpty() ? "UTF-8" : charsetName);
                    } catch (UnsupportedEncodingException | IllegalArgumentException e) {
                        throw new UncheckedIOException(new IOException("Invalid Content-Disposition filename*", e));
                    }
                    break;
                }
            } else if ("filename".equals(key) && filename == null) {
                if (val.length() >= 2 && val.startsWith("\"") && val.endsWith("\"")) {
                    val = val.substring(1, val.length() - 1);
                }
                filename = val;
            }
        }
        if (filename == null || filename.isEmpty() || ".".equals(filename) || "..".equals(filename)
                || filename.contains("/") || filename.contains("\\") || filename.contains("\0")) {
            throw new UncheckedIOException(new IOException("Invalid or missing Content-Disposition filename"));
        }
        for (int i = 0; i < filename.length(); i++) {
            char c = filename.charAt(i);
            if (c < 32 || c == 127) {
                throw new UncheckedIOException(new IOException("Control character in Content-Disposition filename"));
            }
        }
        return filename;
    }

    private static void moveAtomically(Path tmp, Path target) throws IOException {
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
