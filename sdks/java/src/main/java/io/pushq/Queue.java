package io.pushq;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/** A queue as returned by the server. */
public final class Queue {

    @JsonProperty("name")
    private String name;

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

    @JsonProperty("purged_at")
    private Instant purgedAt;

    @JsonProperty("created_at")
    private Instant createdAt;

    @JsonProperty("updated_at")
    private Instant updatedAt;

    @JsonProperty("task_count")
    private Long taskCount;

    @JsonProperty("rate_limit_override")
    private RateLimitOverride rateLimitOverride;

    @JsonProperty("effective_rate_limits")
    private RateLimits effectiveRateLimits;

    @JsonProperty("cooldown_until")
    private Instant cooldownUntil;

    @JsonProperty("last_cooldown")
    private Cooldown lastCooldown;

    public Queue() {
    }

    public String getName() {
        return name;
    }

    /** One of {@code running}, {@code paused}, {@code disabled}. */
    public String getState() {
        return state;
    }

    /**
     * Unfinished tasks (pending, scheduled or running). Only set by
     * {@link Pushq#listQueues} with {@link ListQueuesParams.Builder#taskCounts(boolean)};
     * {@code null} otherwise.
     */
    public Long getTaskCount() {
        return taskCount;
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

    public Instant getPurgedAt() {
        return purgedAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    /**
     * The temporary rate in force (with {@code expiresAt} and {@code source}),
     * or null when there is none.
     */
    public RateLimitOverride getRateLimitOverride() {
        return rateLimitOverride;
    }

    /**
     * The rate limits dispatching uses now: the rate limit override while it
     * is active, otherwise {@link #getRateLimits()}.
     */
    public RateLimits getEffectiveRateLimits() {
        return effectiveRateLimits;
    }

    /**
     * While a 429/503 Retry-After cooldown runs, no new deliveries start
     * before this time; null when there is none. {@link Pushq#resumeQueue}
     * ends it early.
     */
    public Instant getCooldownUntil() {
        return cooldownUntil;
    }

    /** The response that set the current or most recent cooldown; null if never. */
    public Cooldown getLastCooldown() {
        return lastCooldown;
    }

    @Override
    public String toString() {
        return "Queue{name=" + name + ", state=" + state + "}";
    }

    /** The 429/503 response with Retry-After that set a queue's cooldown. */
    public static final class Cooldown {

        @JsonProperty("status")
        private Integer status;

        @JsonProperty("task_id")
        private String taskId;

        @JsonProperty("started_at")
        private Instant startedAt;

        @JsonProperty("until")
        private Instant until;

        public Cooldown() {
        }

        /** HTTP status of the response (429 or 503). */
        public Integer getStatus() {
            return status;
        }

        /** The task whose delivery got the response. */
        public String getTaskId() {
            return taskId;
        }

        public Instant getStartedAt() {
            return startedAt;
        }

        public Instant getUntil() {
            return until;
        }
    }
}
