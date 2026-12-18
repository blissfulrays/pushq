package io.pushq;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;

/** A task as returned by the server. */
public final class Task {

    @JsonProperty("id")
    private String id;

    @JsonProperty("queue")
    private String queue;

    @JsonProperty("state")
    private String state;

    @JsonProperty("url")
    private String url;

    @JsonProperty("method")
    private String method;

    @JsonProperty("headers")
    private Map<String, String> headers;

    @JsonProperty("body_base64")
    private String bodyBase64;

    @JsonProperty("schedule_time")
    private Instant scheduleTime;

    @JsonProperty("created_at")
    private Instant createdAt;

    @JsonProperty("dispatch_deadline_seconds")
    private Double dispatchDeadlineSeconds;

    @JsonProperty("retry")
    private RetryConfig retry;

    @JsonProperty("dispatch_count")
    private Integer dispatchCount;

    @JsonProperty("response_count")
    private Integer responseCount;

    @JsonProperty("first_attempt_at")
    private Instant firstAttemptAt;

    @JsonProperty("finished_at")
    private Instant finishedAt;

    @JsonProperty("last_attempt")
    private LastAttempt lastAttempt;

    @JsonProperty("expires_at")
    private Instant expiresAt;

    @JsonProperty("retry_after_retries")
    private Integer retryAfterRetries;

    public Task() {
    }

    public String getId() {
        return id;
    }

    public String getQueue() {
        return queue;
    }

    /** One of {@code pending}, {@code running}, {@code succeeded}, {@code failed}, {@code expired}. */
    public String getState() {
        return state;
    }

    public String getUrl() {
        return url;
    }

    public String getMethod() {
        return method;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    /** Raw body (base64); only populated with {@code view=full}. */
    public String getBodyBase64() {
        return bodyBase64;
    }

    /**
     * The raw body decoded from {@link #getBodyBase64()}, or {@code null} when
     * absent (only {@code view=full} responses carry it, see
     * {@link Pushq#getTaskFull}).
     */
    public byte[] body() {
        return bodyBase64 == null ? null : Base64.getDecoder().decode(bodyBase64);
    }

    public Instant getScheduleTime() {
        return scheduleTime;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Double getDispatchDeadlineSeconds() {
        return dispatchDeadlineSeconds;
    }

    public RetryConfig getRetry() {
        return retry;
    }

    public Integer getDispatchCount() {
        return dispatchCount;
    }

    public Integer getResponseCount() {
        return responseCount;
    }

    public Instant getFirstAttemptAt() {
        return firstAttemptAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public LastAttempt getLastAttempt() {
        return lastAttempt;
    }

    /** Never delivered from this time on (state {@code expired}); null when unset. */
    public Instant getExpiresAt() {
        return expiresAt;
    }

    /** Retries after 429/503 Retry-After responses that didn't count as attempts. */
    public Integer getRetryAfterRetries() {
        return retryAfterRetries;
    }

    @Override
    public String toString() {
        return "Task{id=" + id + ", queue=" + queue + ", state=" + state + "}";
    }

    /** Summary of the most recent delivery attempt. */
    public static final class LastAttempt {

        @JsonProperty("at")
        private Instant at;

        @JsonProperty("status")
        private Integer status;

        @JsonProperty("error")
        private String error;

        public LastAttempt() {
        }

        public Instant getAt() {
            return at;
        }

        /** HTTP status of the attempt, if a response was received. */
        public Integer getStatus() {
            return status;
        }

        public String getError() {
            return error;
        }
    }
}
