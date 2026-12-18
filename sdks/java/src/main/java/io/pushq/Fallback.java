package io.pushq;

import java.time.Duration;
import java.util.Objects;

/**
 * Opt-in fallback store for {@link Pushq#enqueue}: when creating a task fails
 * because pushq is unreachable or failing (after the client's automatic
 * retries), the task is saved to {@link #getStore() a store} and sent later,
 * instead of the call failing. Client errors (400, 401, 404, 409, ...) are
 * never deferred.
 *
 * <pre>{@code
 * Pushq client = Pushq.builder()
 *     .fallback(Fallback.builder(new DirectoryStore(Paths.get("/var/lib/myapp/pushq")))
 *         .onDropped((info, reason, err) -> log.warn("dropped {}: {}", info.getTaskId(), reason))
 *         .build())
 *     .build();
 * EnqueueResult r = client.enqueue("emails", task); // CREATED or DEFERRED
 * }</pre>
 *
 * <p>Saved tasks are sent by a background daemon thread (unless
 * {@link Builder#autoFlush(boolean) autoFlush} is off): once when the client is
 * built, about a second after a deferral (then backing off up to the poll
 * interval while pushq keeps failing), and every {@link Builder#pollInterval
 * poll interval}. {@link Pushq#flush()} runs a pass on demand; short-lived
 * processes should call it before exiting. {@link Pushq#close()} stops the
 * background thread.
 */
public final class Fallback {

    /** Called after a task was saved to the store. */
    @FunctionalInterface
    public interface DeferredListener {
        void onDeferred(DeferredTaskInfo info, PushqException error);
    }

    /**
     * Called after a saved task reached pushq and was removed from the store.
     * {@code alreadyExisted} is true when pushq already had it (an earlier
     * attempt got through); {@code task} may then be null if it could not be fetched.
     */
    @FunctionalInterface
    public interface DeliveredListener {
        void onDelivered(DeferredTaskInfo info, Task task, boolean alreadyExisted);
    }

    /**
     * Called after a saved task was removed without being created.
     * {@code reason} is {@code "expired"} (its expires_at passed),
     * {@code "max_age"} (saved longer ago than {@link #getMaxAge()}) or
     * {@code "rejected: <code>"} (pushq refused it; {@code error} is set).
     */
    @FunctionalInterface
    public interface DroppedListener {
        void onDropped(DeferredTaskInfo info, String reason, Exception error);
    }

    /** Called on store errors, unreadable records and 401/403 while flushing. */
    @FunctionalInterface
    public interface ErrorListener {
        void onError(Exception error);
    }

    private final FallbackStore store;
    private final Duration maxAge;
    private final Duration pollInterval;
    private final Duration dedupCheckAfter;
    private final boolean autoFlush;
    private final DeferredListener onDeferred;
    private final DeliveredListener onDelivered;
    private final DroppedListener onDropped;
    private final ErrorListener onError;

    private Fallback(Builder b) {
        this.store = b.store;
        this.maxAge = b.maxAge;
        this.pollInterval = b.pollInterval;
        this.dedupCheckAfter = b.dedupCheckAfter;
        this.autoFlush = b.autoFlush;
        this.onDeferred = b.onDeferred;
        this.onDelivered = b.onDelivered;
        this.onDropped = b.onDropped;
        this.onError = b.onError;
    }

    /** Start configuring a fallback that keeps tasks in {@code store}. */
    public static Builder builder(FallbackStore store) {
        return new Builder(store);
    }

    public FallbackStore getStore() {
        return store;
    }

    public Duration getMaxAge() {
        return maxAge;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public Duration getDedupCheckAfter() {
        return dedupCheckAfter;
    }

    public boolean isAutoFlush() {
        return autoFlush;
    }

    DeferredListener onDeferred() {
        return onDeferred;
    }

    DeliveredListener onDelivered() {
        return onDelivered;
    }

    DroppedListener onDropped() {
        return onDropped;
    }

    ErrorListener onError() {
        return onError;
    }

    /** Builder for {@link Fallback}. */
    public static final class Builder {
        private final FallbackStore store;
        private Duration maxAge = Duration.ofHours(24);
        private Duration pollInterval = Duration.ofSeconds(60);
        private Duration dedupCheckAfter = Duration.ofMinutes(50);
        private boolean autoFlush = true;
        private DeferredListener onDeferred;
        private DeliveredListener onDelivered;
        private DroppedListener onDropped;
        private ErrorListener onError;

        private Builder(FallbackStore store) {
            this.store = Objects.requireNonNull(store, "store is required");
        }

        /** Drop saved tasks older than this instead of sending them (default 24h). */
        public Builder maxAge(Duration maxAge) {
            this.maxAge = positive(maxAge, "maxAge");
            return this;
        }

        /**
         * How often the background thread checks the store while idle
         * (default 60s). Zero disables idle polling: passes then run only at
         * startup, after a deferral (repeating with backoff while pushq keeps
         * failing) and on {@link Pushq#flush()}.
         */
        public Builder pollInterval(Duration pollInterval) {
            Objects.requireNonNull(pollInterval, "pollInterval");
            if (pollInterval.isNegative()) {
                throw new IllegalArgumentException("pollInterval must not be negative");
            }
            this.pollInterval = pollInterval;
            return this;
        }

        /**
         * A saved task that may already have reached pushq is looked up before
         * being re-sent once it is older than this (default 50 min): past
         * pushq's task-ID dedup window a re-send could otherwise create it twice.
         */
        public Builder dedupCheckAfter(Duration dedupCheckAfter) {
            Objects.requireNonNull(dedupCheckAfter, "dedupCheckAfter");
            if (dedupCheckAfter.isNegative()) {
                throw new IllegalArgumentException("dedupCheckAfter must not be negative");
            }
            this.dedupCheckAfter = dedupCheckAfter;
            return this;
        }

        /**
         * Send saved tasks from a background daemon thread (default true).
         * When false, call {@link Pushq#flush()} yourself.
         */
        public Builder autoFlush(boolean autoFlush) {
            this.autoFlush = autoFlush;
            return this;
        }

        /** See {@link DeferredListener}. Exceptions it throws are ignored. */
        public Builder onDeferred(DeferredListener listener) {
            this.onDeferred = listener;
            return this;
        }

        /** See {@link DeliveredListener}. Exceptions it throws are ignored. */
        public Builder onDelivered(DeliveredListener listener) {
            this.onDelivered = listener;
            return this;
        }

        /** See {@link DroppedListener}. Exceptions it throws are ignored. */
        public Builder onDropped(DroppedListener listener) {
            this.onDropped = listener;
            return this;
        }

        /** See {@link ErrorListener}. Exceptions it throws are ignored. */
        public Builder onError(ErrorListener listener) {
            this.onError = listener;
            return this;
        }

        public Fallback build() {
            return new Fallback(this);
        }

        private static Duration positive(Duration d, String name) {
            Objects.requireNonNull(d, name);
            if (d.isNegative() || d.isZero()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return d;
        }
    }
}
