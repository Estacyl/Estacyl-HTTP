package io.github.estacyl.http;

import java.util.*;
import java.util.function.BiPredicate;
import java.util.regex.Pattern;

/**
 * Immutable, case-insensitive HTTP headers.
 * Implements {@link Map} for 0.2/0.3 source compatibility and mirrors Java 21 {@code java.net.http.HttpHeaders}.
 */
public final class HttpHeaders extends AbstractMap<String, List<String>> {
    static final Pattern TOKEN = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");
    static final HttpHeaders EMPTY = new HttpHeaders(Collections.emptyMap());

    private static final Set<String> MANAGED = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "host", "content-length", "transfer-encoding", "connection", "keep-alive",
            "upgrade", "expect", "te", "trailer", "proxy-connection", "proxy-authorization"
    )));

    private static final Set<String> WEBSOCKET_RESERVED = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "sec-websocket-key", "sec-websocket-version", "sec-websocket-accept",
            "sec-websocket-protocol", "sec-websocket-extensions"
    )));

    private static final Set<String> SENSITIVE = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "authorization", "proxy-authorization", "cookie", "set-cookie"
    )));

    private final Map<String, List<String>> values;

    private HttpHeaders(Map<String, List<String>> source) {
        Map<String, List<String>> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, List<String>> entry : source.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey(), "header name");
            List<String> list = Objects.requireNonNull(entry.getValue(), "header values");
            if (list.isEmpty()) {
                continue;
            }
            List<String> target = result.computeIfAbsent(key, k -> new ArrayList<>());
            for (String v : list) {
                target.add(Objects.requireNonNull(v, "header value"));
            }
        }
        result.replaceAll((k, v) -> Collections.unmodifiableList(v));
        this.values = Collections.unmodifiableMap(result);
    }

    @Override
    public Set<Entry<String, List<String>>> entrySet() {
        return values.entrySet();
    }

    @Override
    public List<String> get(Object key) {
        if (!(key instanceof String)) {
            return null;
        }
        return values.get(key);
    }

    @Override
    public boolean containsKey(Object key) {
        return key instanceof String && values.containsKey(key);
    }

    public Map<String, List<String>> map() {
        return values;
    }

    public List<String> allValues(String name) {
        List<String> v = values.get(Objects.requireNonNull(name, "name"));
        return v == null ? Collections.emptyList() : v;
    }

    public Optional<String> firstValue(String name) {
        List<String> v = allValues(name);
        return v.isEmpty() ? Optional.empty() : Optional.of(v.get(0));
    }

    public OptionalLong firstValueAsLong(String name) {
        Optional<String> v = firstValue(name);
        return v.isPresent() ? OptionalLong.of(Long.parseLong(v.get().trim())) : OptionalLong.empty();
    }

    public static HttpHeaders of(Map<String, List<String>> source, BiPredicate<String, String> filter) {
        Objects.requireNonNull(source, "headerMap");
        Objects.requireNonNull(filter, "filter");
        Map<String, List<String>> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, List<String>> entry : source.entrySet()) {
            String name = Objects.requireNonNull(entry.getKey(), "header name");
            List<String> list = Objects.requireNonNull(entry.getValue(), "header values");
            for (String v : list) {
                Objects.requireNonNull(v, "header value");
                if (filter.test(name, v)) {
                    result.computeIfAbsent(name, k -> new ArrayList<>()).add(v);
                }
            }
        }
        return result.isEmpty() ? EMPTY : new HttpHeaders(result);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj instanceof HttpHeaders) {
            HttpHeaders other = (HttpHeaders) obj;
            if (values.size() != other.values.size()) {
                return false;
            }
            for (Map.Entry<String, List<String>> e : values.entrySet()) {
                List<String> ov = other.values.get(e.getKey());
                if (!e.getValue().equals(ov)) {
                    return false;
                }
            }
            return true;
        }
        return super.equals(obj);
    }

    @Override
    public int hashCode() {
        int h = 0;
        for (Map.Entry<String, List<String>> e : values.entrySet()) {
            h += e.getKey().toLowerCase(Locale.ROOT).hashCode() ^ e.getValue().hashCode();
        }
        return h;
    }

    /**
     * Returns a string representation with sensitive credential headers redacted.
     */
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append('{');
        boolean first = true;
        for (Map.Entry<String, List<String>> e : values.entrySet()) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(e.getKey()).append('=');
            if (isSensitiveHeader(e.getKey())) {
                sb.append("[REDACTED]");
            } else {
                sb.append(e.getValue());
            }
        }
        sb.append('}');
        return sb.toString();
    }

    static boolean isSensitiveHeader(String name) {
        return name != null && SENSITIVE.contains(name.toLowerCase(Locale.ROOT));
    }

    static void validate(String name, String value) {
        validateTokenAndValue(name, value);
        if (MANAGED.contains(name.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Managed header: " + name);
        }
    }

    static void validateWebSocketHeader(String name, String value) {
        validate(name, value);
        if (WEBSOCKET_RESERVED.contains(name.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Reserved WebSocket header: " + name);
        }
    }

    static void validateTokenAndValue(String name, String value) {
        if (name == null || !TOKEN.matcher(name).matches() || value == null) {
            throw new IllegalArgumentException("Invalid header");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if ((c < 32 && c != '\t') || c == 127 || c > 255) {
                throw new IllegalArgumentException("Invalid header value");
            }
        }
    }

    static HttpHeaders copy(Map<String, List<String>> source) {
        if (source == null || source.isEmpty()) {
            return EMPTY;
        }
        return new HttpHeaders(source);
    }
}
