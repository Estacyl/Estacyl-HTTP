package io.github.estacyl.http;

import java.time.Duration;
import java.util.Objects;

/** Opt-in bounded retries of bodyless idempotent GET/HEAD/OPTIONS on 502, 503 or 504 only. */
public final class RetryPolicy {
    private final int attempts;
    private final Duration delay;

    private RetryPolicy(int attempts, Duration delay) {
        if (attempts < 1 || attempts > 5) {
            throw new IllegalArgumentException("Attempts must be 1..5");
        }
        Objects.requireNonNull(delay, "delay");
        if (delay.isNegative() || delay.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException("Delay must be 0..30s");
        }
        this.attempts = attempts;
        this.delay = delay;
    }

    public static RetryPolicy none() {
        return new RetryPolicy(1, Duration.ZERO);
    }

    public static RetryPolicy transientStatuses(int maxAttempts, Duration delay) {
        return new RetryPolicy(maxAttempts, delay);
    }

    public int maxAttempts() {
        return attempts;
    }

    public Duration delay() {
        return delay;
    }

    boolean shouldRetry(HttpRequest request, int status, boolean retryAfter, int attempt) {
        if (attempt >= attempts || retryAfter) {
            return false;
        }
        if (request.bodyPublisher() != null) {
            return false;
        }
        String method = request.method();
        return ("GET".equals(method) || "HEAD".equals(method) || "OPTIONS".equals(method))
                && (status == 502 || status == 503 || status == 504);
    }
}
