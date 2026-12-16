package io.pushq;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * GCP Cloud Tasks-style retry configuration. All fields are optional; only the
 * fields you set are serialized, so a partial {@code RetryConfig} on a task
 * overrides just those fields of the queue's retry config.
 *
 * <p>The Retry-After settings ({@code maxCooldownSeconds},
 * {@code retryAfterCountsAsAttempt}, {@code maxRetryAfterRetries}) apply to
 * queues only; a task's retry override ignores them.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class RetryConfig {

    @JsonProperty("max_attempts")
    private Integer maxAttempts;

    @JsonProperty("max_retry_duration_seconds")
    private Double maxRetryDurationSeconds;

    @JsonProperty("min_backoff_seconds")
    private Double minBackoffSeconds;

    @JsonProperty("max_backoff_seconds")
    private Double maxBackoffSeconds;

    @JsonProperty("max_doublings")
    private Integer maxDoublings;

    @JsonProperty("max_cooldown_seconds")
    private Double maxCooldownSeconds;

    @JsonProperty("retry_after_counts_as_attempt")
    private Boolean retryAfterCountsAsAttempt;

    @JsonProperty("max_retry_after_retries")
    private Integer maxRetryAfterRetries;

    public RetryConfig() {
    }

    private RetryConfig(Builder b) {
        this.maxAttempts = b.maxAttempts;
        this.maxRetryDurationSeconds = b.maxRetryDurationSeconds;
        this.minBackoffSeconds = b.minBackoffSeconds;
        this.maxBackoffSeconds = b.maxBackoffSeconds;
        this.maxDoublings = b.maxDoublings;
        this.maxCooldownSeconds = b.maxCooldownSeconds;
        this.retryAfterCountsAsAttempt = b.retryAfterCountsAsAttempt;
        this.maxRetryAfterRetries = b.maxRetryAfterRetries;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Attempts including the first; -1 = unlimited. */
    public Integer getMaxAttempts() {
        return maxAttempts;
    }

    /** Max retry window measured from the first attempt; 0 = unlimited. */
    public Double getMaxRetryDurationSeconds() {
        return maxRetryDurationSeconds;
    }

    public Double getMinBackoffSeconds() {
        return minBackoffSeconds;
    }

    public Double getMaxBackoffSeconds() {
        return maxBackoffSeconds;
    }

    public Integer getMaxDoublings() {
        return maxDoublings;
    }

    /** Longest a 429/503 response with Retry-After stops the queue (queue only). */
    public Double getMaxCooldownSeconds() {
        return maxCooldownSeconds;
    }

    /** Whether a 429/503 response with Retry-After counts toward max attempts (queue only). */
    public Boolean getRetryAfterCountsAsAttempt() {
        return retryAfterCountsAsAttempt;
    }

    /** Cap on uncounted Retry-After retries per task (queue only). */
    public Integer getMaxRetryAfterRetries() {
        return maxRetryAfterRetries;
    }

    public static final class Builder {
        private Integer maxAttempts;
        private Double maxRetryDurationSeconds;
        private Double minBackoffSeconds;
        private Double maxBackoffSeconds;
        private Integer maxDoublings;
        private Double maxCooldownSeconds;
        private Boolean retryAfterCountsAsAttempt;
        private Integer maxRetryAfterRetries;

        private Builder() {
        }

        /** Attempts including the first; -1 = unlimited. */
        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        /** Retry window from the first attempt; 0 = unlimited. */
        public Builder maxRetryDurationSeconds(double maxRetryDurationSeconds) {
            this.maxRetryDurationSeconds = maxRetryDurationSeconds;
            return this;
        }

        public Builder minBackoffSeconds(double minBackoffSeconds) {
            this.minBackoffSeconds = minBackoffSeconds;
            return this;
        }

        public Builder maxBackoffSeconds(double maxBackoffSeconds) {
            this.maxBackoffSeconds = maxBackoffSeconds;
            return this;
        }

        /** Backoff doubles this many times, then grows linearly, capped at max backoff. */
        public Builder maxDoublings(int maxDoublings) {
            this.maxDoublings = maxDoublings;
            return this;
        }

        /**
         * Queue only. Longest a 429 or 503 response with a {@code Retry-After}
         * header stops the queue, 0 to 86400 seconds (default 30).
         */
        public Builder maxCooldownSeconds(double maxCooldownSeconds) {
            this.maxCooldownSeconds = maxCooldownSeconds;
            return this;
        }

        /**
         * Queue only. Whether a 429 or 503 response with a {@code Retry-After}
         * header counts as an attempt toward max attempts (default true).
         * {@code false} is sent, so it can be turned off.
         */
        public Builder retryAfterCountsAsAttempt(boolean retryAfterCountsAsAttempt) {
            this.retryAfterCountsAsAttempt = retryAfterCountsAsAttempt;
            return this;
        }

        /**
         * Queue only. When {@code retryAfterCountsAsAttempt} is false: how many
         * uncounted Retry-After retries a task may have before it fails (and is
         * dead-lettered), 1 to 10000 (default 100).
         */
        public Builder maxRetryAfterRetries(int maxRetryAfterRetries) {
            this.maxRetryAfterRetries = maxRetryAfterRetries;
            return this;
        }

        public RetryConfig build() {
            return new RetryConfig(this);
        }
    }
}
