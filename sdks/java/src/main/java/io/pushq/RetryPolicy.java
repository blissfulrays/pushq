package io.pushq;

import java.time.Duration;
import java.util.Objects;

/**
 * How the client retries requests that failed because of pushq or the network
 * (connection errors, timeouts, HTTP 502/503/504, 429 and, for calls that are
 * safe to repeat, 500). Not to be confused with {@link RetryConfig}, which
 * controls how pushq retries <em>task deliveries</em>.
 *
 * <p>Delays use exponential backoff with full jitter: before retry {@code n}
 * the client waits a random time between 0 and
 * {@code min(maxDelay, initialDelay * 2^n)}, or the server's
 * {@code Retry-After} on 429/503. Retrying stops once the next wait would take
 * the total time past {@code maxElapsed}; the last error is then thrown.
 *
 * <pre>{@code
 * Pushq client = Pushq.builder()
 *     .retry(RetryPolicy.builder().maxElapsed(Duration.ofSeconds(10)).build())
 *     .build();
 * Pushq noRetries = Pushq.builder().noRetry().build();
 * }</pre>
 */
public final class RetryPolicy {

    /** The default policy: 0.5s initial delay, 10s max delay, 30s budget. */
    public static final RetryPolicy DEFAULT = builder().build();

    /** A single attempt per call, no retries. */
    public static final RetryPolicy NONE = builder().maxElapsed(Duration.ZERO).build();

    private final Duration maxElapsed;
    private final Duration initialDelay;
    private final Duration maxDelay;

    private RetryPolicy(Builder b) {
        this.maxElapsed = b.maxElapsed;
        this.initialDelay = b.initialDelay;
        this.maxDelay = b.maxDelay;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Total time budget for one call including all retries; zero disables retries. */
    public Duration getMaxElapsed() {
        return maxElapsed;
    }

    /** Upper bound of the first (jittered) delay. */
    public Duration getInitialDelay() {
        return initialDelay;
    }

    /** Cap on the upper bound of any single (jittered) delay. */
    public Duration getMaxDelay() {
        return maxDelay;
    }

    /** Whether this policy allows any retry at all. */
    public boolean isEnabled() {
        return !maxElapsed.isZero() && !maxElapsed.isNegative();
    }

    @Override
    public String toString() {
        return "RetryPolicy{maxElapsed=" + maxElapsed + ", initialDelay=" + initialDelay
                + ", maxDelay=" + maxDelay + "}";
    }

    /** Builder for {@link RetryPolicy}. */
    public static final class Builder {
        private Duration maxElapsed = Duration.ofSeconds(30);
        private Duration initialDelay = Duration.ofMillis(500);
        private Duration maxDelay = Duration.ofSeconds(10);

        private Builder() {
        }

        /** Total time budget for one call including retries (default 30s); zero disables retries. */
        public Builder maxElapsed(Duration maxElapsed) {
            this.maxElapsed = nonNegative(maxElapsed, "maxElapsed");
            return this;
        }

        /** Upper bound of the first delay (default 0.5s); doubles on every retry. */
        public Builder initialDelay(Duration initialDelay) {
            this.initialDelay = nonNegative(initialDelay, "initialDelay");
            return this;
        }

        /** Cap on the delay bound (default 10s). */
        public Builder maxDelay(Duration maxDelay) {
            this.maxDelay = nonNegative(maxDelay, "maxDelay");
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(this);
        }

        private static Duration nonNegative(Duration d, String name) {
            Objects.requireNonNull(d, name);
            if (d.isNegative()) {
                throw new IllegalArgumentException(name + " must not be negative");
            }
            return d;
        }
    }
}
