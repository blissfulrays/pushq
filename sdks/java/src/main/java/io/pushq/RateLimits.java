package io.pushq;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Per-queue dispatch rate limits. All fields are optional; unset fields take
 * server defaults.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class RateLimits {

    @JsonProperty("max_dispatches_per_second")
    private Double maxDispatchesPerSecond;

    @JsonProperty("max_dispatches_per_hour")
    private Integer maxDispatchesPerHour;

    @JsonProperty("max_burst_size")
    private Integer maxBurstSize;

    @JsonProperty("max_concurrent_dispatches")
    private Integer maxConcurrentDispatches;

    @JsonProperty("min_dispatches_per_second")
    private Double minDispatchesPerSecond;

    @JsonProperty("min_dispatches_per_hour")
    private Integer minDispatchesPerHour;

    @JsonProperty("override_duration_seconds")
    private Double overrideDurationSeconds;

    public RateLimits() {
    }

    private RateLimits(Builder b) {
        this.maxDispatchesPerSecond = b.maxDispatchesPerSecond;
        this.maxDispatchesPerHour = b.maxDispatchesPerHour;
        this.maxBurstSize = b.maxBurstSize;
        this.maxConcurrentDispatches = b.maxConcurrentDispatches;
        this.minDispatchesPerSecond = b.minDispatchesPerSecond;
        this.minDispatchesPerHour = b.minDispatchesPerHour;
        this.overrideDurationSeconds = b.overrideDurationSeconds;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Double getMaxDispatchesPerSecond() {
        return maxDispatchesPerSecond;
    }

    /**
     * Set only when the queue uses an hourly rate; {@link #getMaxDispatchesPerSecond()}
     * is then derived from it (per hour / 3600).
     */
    public Integer getMaxDispatchesPerHour() {
        return maxDispatchesPerHour;
    }

    /** In responses this is the resolved effective burst. */
    public Integer getMaxBurstSize() {
        return maxBurstSize;
    }

    public Integer getMaxConcurrentDispatches() {
        return maxConcurrentDispatches;
    }

    /**
     * Lowest rate a {@code Pushq-Rate-Factor} response header can lower the
     * queue to, per second. In responses it is always set (derived from
     * {@link #getMinDispatchesPerHour()} in hourly mode).
     */
    public Double getMinDispatchesPerSecond() {
        return minDispatchesPerSecond;
    }

    /** Lowest rate a {@code Pushq-Rate-Factor} response header can lower the queue to; set only in hourly mode. */
    public Integer getMinDispatchesPerHour() {
        return minDispatchesPerHour;
    }

    /** How long a rate override set by a {@code Pushq-Rate-Factor} response header lasts. */
    public Double getOverrideDurationSeconds() {
        return overrideDurationSeconds;
    }

    public static final class Builder {
        private Double maxDispatchesPerSecond;
        private Integer maxDispatchesPerHour;
        private Integer maxBurstSize;
        private Integer maxConcurrentDispatches;
        private Double minDispatchesPerSecond;
        private Integer minDispatchesPerHour;
        private Double overrideDurationSeconds;

        private Builder() {
        }

        public Builder maxDispatchesPerSecond(double maxDispatchesPerSecond) {
            this.maxDispatchesPerSecond = maxDispatchesPerSecond;
            return this;
        }

        /**
         * Dispatches per hour, spread evenly across the hour. Use instead of
         * {@link #maxDispatchesPerSecond(double)} and {@link #maxBurstSize(int)};
         * combining them is rejected. On a queue patch, setting it switches the
         * queue to hourly mode; setting the per-second rate switches it back.
         */
        public Builder maxDispatchesPerHour(int maxDispatchesPerHour) {
            this.maxDispatchesPerHour = maxDispatchesPerHour;
            return this;
        }

        /** 0 (or unset) = auto: clamp(ceil(rate), 1, 500). */
        public Builder maxBurstSize(int maxBurstSize) {
            this.maxBurstSize = maxBurstSize;
            return this;
        }

        public Builder maxConcurrentDispatches(int maxConcurrentDispatches) {
            this.maxConcurrentDispatches = maxConcurrentDispatches;
            return this;
        }

        /**
         * Floor a {@code Pushq-Rate-Factor} response header can lower a
         * per-second queue to (default one per hour, 1/3600). Not allowed with
         * {@link #maxDispatchesPerHour(int)}; use {@link #minDispatchesPerHour(int)}.
         */
        public Builder minDispatchesPerSecond(double minDispatchesPerSecond) {
            this.minDispatchesPerSecond = minDispatchesPerSecond;
            return this;
        }

        /**
         * Floor a {@code Pushq-Rate-Factor} response header can lower an hourly
         * queue to (default 1). Only with {@link #maxDispatchesPerHour(int)}.
         */
        public Builder minDispatchesPerHour(int minDispatchesPerHour) {
            this.minDispatchesPerHour = minDispatchesPerHour;
            return this;
        }

        /**
         * How long a rate override set by a {@code Pushq-Rate-Factor} response
         * header lasts; each new factor restarts it. Default 21600 (6 hours),
         * up to 2592000 (30 days).
         */
        public Builder overrideDurationSeconds(double overrideDurationSeconds) {
            this.overrideDurationSeconds = overrideDurationSeconds;
            return this;
        }

        public RateLimits build() {
            return new RateLimits(this);
        }
    }
}
