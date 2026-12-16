package io.pushq;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Partial queue update for {@link Pushq#patchQueue}: only the fields you set
 * are sent. Unlike upsert, a patch can also change the queue's run state
 * ({@code running}, {@code paused}, {@code disabled}) and set or clear a
 * temporary {@link RateLimitOverride}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class QueuePatch {

    @JsonProperty("state")
    private String state;

    @JsonProperty("rate_limits")
    private RateLimits rateLimits;

    @JsonProperty("retry")
    private RetryConfig retry;

    @JsonProperty("target")
    private Target target;

    @JsonProperty("dead_letter_queue")
    private String deadLetterQueue;

    @JsonProperty("rate_limit_override")
    private RateLimitOverride rateLimitOverride;

    /** Sent as {@code "rate_limit_override": null} by {@link Pushq#patchQueue}. */
    @JsonIgnore
    private boolean clearRateLimitOverride;

    public QueuePatch() {
    }

    private QueuePatch(Builder b) {
        this.state = b.state;
        this.rateLimits = b.rateLimits;
        this.retry = b.retry;
        this.target = b.target;
        this.deadLetterQueue = b.deadLetterQueue;
        this.rateLimitOverride = b.rateLimitOverride;
        this.clearRateLimitOverride = b.clearRateLimitOverride;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getState() {
        return state;
    }

    public RateLimits getRateLimits() {
        return rateLimits;
    }

    public RetryConfig getRetry() {
        return retry;
    }

    public Target getTarget() {
        return target;
    }

    public String getDeadLetterQueue() {
        return deadLetterQueue;
    }

    /** The override to set, or null when this patch leaves it unchanged or clears it. */
    public RateLimitOverride getRateLimitOverride() {
        return rateLimitOverride;
    }

    /** True when this patch clears the queue's rate limit override. */
    @JsonIgnore
    public boolean isClearRateLimitOverride() {
        return clearRateLimitOverride;
    }

    public static final class Builder {
        private String state;
        private RateLimits rateLimits;
        private RetryConfig retry;
        private Target target;
        private String deadLetterQueue;
        private RateLimitOverride rateLimitOverride;
        private boolean clearRateLimitOverride;

        private Builder() {
        }

        /** One of {@code running}, {@code paused}, {@code disabled}. */
        public Builder state(String state) {
            this.state = state;
            return this;
        }

        public Builder rateLimits(RateLimits rateLimits) {
            this.rateLimits = rateLimits;
            return this;
        }

        public Builder retry(RetryConfig retry) {
            this.retry = retry;
            return this;
        }

        public Builder target(Target target) {
            this.target = target;
            return this;
        }

        public Builder deadLetterQueue(String deadLetterQueue) {
            this.deadLetterQueue = deadLetterQueue;
            return this;
        }

        /**
         * Temporarily replace the queue's rate until the override expires.
         * Changing {@code rateLimits} does not touch an active override.
         * Passing null leaves the override unchanged (it is not sent); use
         * {@link #clearRateLimitOverride()} to remove it.
         */
        public Builder rateLimitOverride(RateLimitOverride rateLimitOverride) {
            this.rateLimitOverride = rateLimitOverride;
            this.clearRateLimitOverride = false;
            return this;
        }

        /**
         * Remove the queue's rate limit override now (sent as
         * {@code "rate_limit_override": null}). Replaces any override set on
         * this builder.
         */
        public Builder clearRateLimitOverride() {
            this.rateLimitOverride = null;
            this.clearRateLimitOverride = true;
            return this;
        }

        public QueuePatch build() {
            return new QueuePatch(this);
        }
    }
}
