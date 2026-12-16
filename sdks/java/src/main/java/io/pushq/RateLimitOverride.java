package io.pushq;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * A temporary rate that replaces the queue's base rate until it expires.
 *
 * <p>Set it with {@link QueuePatch.Builder#rateLimitOverride(RateLimitOverride)}
 * and clear it with {@link QueuePatch.Builder#clearRateLimitOverride()}. Give
 * the rate in the queue's own unit ({@code maxDispatchesPerHour} on an hourly
 * queue, otherwise {@code maxDispatchesPerSecond} and optionally
 * {@code maxBurstSize}) and either {@code expiresInSeconds} or
 * {@code expiresAt} (at most 30 days ahead):
 *
 * <pre>{@code
 * client.patchQueue("emails", QueuePatch.builder()
 *     .rateLimitOverride(RateLimitOverride.builder()
 *         .maxDispatchesPerHour(250)
 *         .expiresInSeconds(21600)
 *         .build())
 *     .build());
 * }</pre>
 *
 * <p>On a returned queue ({@link Queue#getRateLimitOverride()}),
 * {@code expiresAt} is set and {@link #getSource()} says who set it.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class RateLimitOverride {

    @JsonProperty("max_dispatches_per_second")
    private Double maxDispatchesPerSecond;

    @JsonProperty("max_dispatches_per_hour")
    private Integer maxDispatchesPerHour;

    @JsonProperty("max_burst_size")
    private Integer maxBurstSize;

    @JsonProperty("expires_in_seconds")
    private Double expiresInSeconds;

    @JsonProperty("expires_at")
    private Instant expiresAt;

    @JsonProperty("source")
    private String source;

    public RateLimitOverride() {
    }

    private RateLimitOverride(Builder b) {
        this.maxDispatchesPerSecond = b.maxDispatchesPerSecond;
        this.maxDispatchesPerHour = b.maxDispatchesPerHour;
        this.maxBurstSize = b.maxBurstSize;
        this.expiresInSeconds = b.expiresInSeconds;
        this.expiresAt = b.expiresAt;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Double getMaxDispatchesPerSecond() {
        return maxDispatchesPerSecond;
    }

    /** Set only on an hourly queue. */
    public Integer getMaxDispatchesPerHour() {
        return maxDispatchesPerHour;
    }

    public Integer getMaxBurstSize() {
        return maxBurstSize;
    }

    /** Request only: the server answers with {@link #getExpiresAt()}. */
    public Double getExpiresInSeconds() {
        return expiresInSeconds;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    /**
     * Response only: {@code api} (set with a patch) or {@code response} (set by
     * a {@code Pushq-Rate-Factor} response header).
     */
    public String getSource() {
        return source;
    }

    public static final class Builder {
        private Double maxDispatchesPerSecond;
        private Integer maxDispatchesPerHour;
        private Integer maxBurstSize;
        private Double expiresInSeconds;
        private Instant expiresAt;

        private Builder() {
        }

        /** Temporary per-second rate, for a per-second queue. */
        public Builder maxDispatchesPerSecond(double maxDispatchesPerSecond) {
            this.maxDispatchesPerSecond = maxDispatchesPerSecond;
            return this;
        }

        /** Temporary hourly rate, for an hourly queue. */
        public Builder maxDispatchesPerHour(int maxDispatchesPerHour) {
            this.maxDispatchesPerHour = maxDispatchesPerHour;
            return this;
        }

        /** Temporary burst, with {@link #maxDispatchesPerSecond(double)}. */
        public Builder maxBurstSize(int maxBurstSize) {
            this.maxBurstSize = maxBurstSize;
            return this;
        }

        /** Override lasts this long from now. Exclusive with {@link #expiresAt}. */
        public Builder expiresInSeconds(double expiresInSeconds) {
            this.expiresInSeconds = expiresInSeconds;
            return this;
        }

        /** Override ends at this time. Exclusive with {@link #expiresInSeconds}. */
        public Builder expiresAt(Instant expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        public RateLimitOverride build() {
            return new RateLimitOverride(this);
        }
    }
}
