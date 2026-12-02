package io.github.estacyl.http;

import java.io.*;
import java.nio.file.Path;
import java.util.*;

/** Streaming multipart/form-data. A fresh stream is opened for each send. */
public final class MultipartBody implements HttpRequest.BodyPublisher {
    private final String boundary;
    private final List<Part> parts;

    private MultipartBody(Builder b) {
        this.boundary = "estacyl-" + UUID.randomUUID().toString();
        this.parts = Collections.unmodifiableList(new ArrayList<>(b.parts));
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public String contentType() {
        return "multipart/form-data; boundary=" + boundary;
    }

    @Override
    public long contentLength() {
        return -1; // files/streams may vary between sends
    }

    @Override
    public boolean isRepeatable() {
        for (Part p : parts) {
            if (!p.body.isRepeatable()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public InputStream openStream() {
        List<HttpRequest.BodyPublisher> segments = new ArrayList<>();
        for (Part p : parts) {
            String h = "--" + boundary + "\r\nContent-Disposition: form-data; name=\"" + p.name + "\"";
            if (p.filename != null) {
                h += "; filename=\"" + p.filename + "\"";
            }
            h += "\r\nContent-Type: " + p.type + "\r\n\r\n";
            segments.add(HttpRequest.BodyPublishers.ofString(h));
            segments.add(p.body);
            segments.add(HttpRequest.BodyPublishers.ofString("\r\n"));
        }
        segments.add(HttpRequest.BodyPublishers.ofString("--" + boundary + "--\r\n"));
        return new InputStream() {
            private int pos;
            private InputStream current;
            private boolean closed;

            @Override
            public int read() throws IOException {
                byte[] b = new byte[1];
                int n = read(b, 0, 1);
                return n < 0 ? -1 : b[0] & 255;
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
                    throw new IOException("Multipart stream closed");
                }
                while (true) {
                    if (current == null) {
                        if (pos == segments.size()) {
                            return -1;
                        }
                        current = segments.get(pos++).openStream();
                        if (current == null) {
                            throw new IOException("Part returned null stream");
                        }
                    }
                    int n = current.read(b, off, len);
                    if (n >= 0) {
                        return n;
                    }
                    InputStream exhausted = current;
                    current = null;
                    exhausted.close();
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

    private static String quoted(String value) {
        Objects.requireNonNull(value);
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Empty multipart name");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 32 || c == 127 || c == '"' || c == '\\') {
                throw new IllegalArgumentException("Invalid multipart name");
            }
        }
        return value;
    }

    private static final class Part {
        final String name, filename, type;
        final HttpRequest.BodyPublisher body;

        Part(String name, String filename, String type, HttpRequest.BodyPublisher body) {
            this.name = quoted(name);
            this.filename = filename == null ? null : quoted(filename);
            HttpHeaders.validate("Content-Type", type);
            this.type = type;
            this.body = Objects.requireNonNull(body);
        }
    }

    public static final class Builder {
        private final List<Part> parts = new ArrayList<>();

        public Builder text(String name, String value) {
            return part(name, null, "text/plain; charset=UTF-8", HttpRequest.BodyPublishers.ofString(value));
        }

        public Builder file(String name, Path path, String contentType) {
            Objects.requireNonNull(path, "path");
            Path fileName = path.getFileName();
            return part(name, fileName == null ? "file" : fileName.toString(), contentType,
                    HttpRequest.BodyPublishers.ofFile(path));
        }

        public Builder part(String name, String filename, String contentType, HttpRequest.BodyPublisher body) {
            parts.add(new Part(name, filename, contentType, body));
            return this;
        }

        public MultipartBody build() {
            return new MultipartBody(this);
        }
    }
}
