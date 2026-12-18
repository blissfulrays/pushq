package io.pushq;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A task to enqueue. Build with {@link #builder()}:
 *
 * <pre>{@code
 * TaskCreate task = TaskCreate.builder()
 *     .taskId("order-1234")                 // optional, for dedup
 *     .path("/hooks/charge")                // or .url("https://...")
 *     .jsonBody(new ChargeOrder(1234))      // any POJO/record/Map, or .body(byte[])
 *     .delaySeconds(30)                     // or .scheduleTime(Instant)
 *     .retry(RetryConfig.builder().maxAttempts(5).build())
 *     .build();
 * }</pre>
 *
 * <p>Only fields you set are serialized. Mutually exclusive pairs
 * ({@code url}/{@code path}, {@code body}/{@code jsonBody},
 * {@code scheduleTime}/{@code delaySeconds},
 * {@code expiresAt}/{@code expireAfterSeconds}) are validated at
 * {@link Builder#build()}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class TaskCreate {

    @JsonProperty("task_id")
    private final String taskId;

    @JsonProperty("url")
    private final String url;

    @JsonProperty("path")
    private final String path;

    @JsonProperty("method")
    private final String method;

    @JsonProperty("headers")
    private final Map<String, String> headers;

    @JsonProperty("body_base64")
    private final String bodyBase64;

    @JsonIgnore
    private final Object jsonBody;

    @JsonProperty("json_body")
    private final JsonNode jsonBodyTree;

    @JsonProperty("schedule_time")
    private final Instant scheduleTime;

    @JsonProperty("delay_seconds")
    private final Double delaySeconds;

    @JsonProperty("dispatch_deadline_seconds")
    private final Double dispatchDeadlineSeconds;

    @JsonProperty("expires_at")
    private final Instant expiresAt;

    @JsonProperty("expire_after_seconds")
    private final Double expireAfterSeconds;

    @JsonProperty("retry")
    private final RetryConfig retry;

    @JsonProperty("create_queue")
    private final QueueConfig createQueue;

    private TaskCreate(Builder b) {
        this.taskId = b.taskId;
        this.url = b.url;
        this.path = b.path;
        this.method = b.method;
        this.headers = b.headers;
        this.bodyBase64 = b.bodyBase64;
        this.jsonBody = b.jsonBody;
        this.jsonBodyTree = b.jsonBody == null ? null : b.jsonMapper.valueToTree(b.jsonBody);
        this.scheduleTime = b.scheduleTime;
        this.delaySeconds = b.delaySeconds;
        this.dispatchDeadlineSeconds = b.dispatchDeadlineSeconds;
        this.expiresAt = b.expiresAt;
        this.expireAfterSeconds = b.expireAfterSeconds;
        this.retry = b.retry;
        this.createQueue = b.createQueue;
    }

    private TaskCreate(TaskCreate src, String taskId) {
        this.taskId = taskId;
        this.url = src.url;
        this.path = src.path;
        this.method = src.method;
        this.headers = src.headers;
        this.bodyBase64 = src.bodyBase64;
        this.jsonBody = src.jsonBody;
        this.jsonBodyTree = src.jsonBodyTree;
        this.scheduleTime = src.scheduleTime;
        this.delaySeconds = src.delaySeconds;
        this.dispatchDeadlineSeconds = src.dispatchDeadlineSeconds;
        this.expiresAt = src.expiresAt;
        this.expireAfterSeconds = src.expireAfterSeconds;
        this.retry = src.retry;
        this.createQueue = src.createQueue;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** A copy of this task with the given ID; this instance is left untouched. */
    TaskCreate withTaskId(String taskId) {
        return new TaskCreate(this, taskId);
    }

    /** This task if it has an ID, else a copy with a fresh UUIDv7 ID. */
    TaskCreate withGeneratedId() {
        return taskId == null || taskId.isEmpty() ? withTaskId(Uuid7.generate()) : this;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getUrl() {
        return url;
    }

    public String getPath() {
        return path;
    }

    public String getMethod() {
        return method;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public String getBodyBase64() {
        return bodyBase64;
    }

    /** The object passed to {@link Builder#jsonBody}, as given. */
    public Object getJsonBody() {
        return jsonBody;
    }

    public Instant getScheduleTime() {
        return scheduleTime;
    }

    public Double getDelaySeconds() {
        return delaySeconds;
    }

    public Double getDispatchDeadlineSeconds() {
        return dispatchDeadlineSeconds;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    public Double getExpireAfterSeconds() {
        return expireAfterSeconds;
    }

    public RetryConfig getRetry() {
        return retry;
    }

    public QueueConfig getCreateQueue() {
        return createQueue;
    }

    public static final class Builder {
        private String taskId;
        private String url;
        private String path;
        private String method;
        private Map<String, String> headers;
        private String bodyBase64;
        private Object jsonBody;
        private ObjectMapper jsonMapper = Json.BODY_MAPPER;
        private boolean hasJsonBody;
        private Instant scheduleTime;
        private Double delaySeconds;
        private Double dispatchDeadlineSeconds;
        private Instant expiresAt;
        private Double expireAfterSeconds;
        private RetryConfig retry;
        private QueueConfig createQueue;

        private Builder() {
        }

        /**
         * Client-chosen ID for deduplication; the server answers 409
         * {@code already_exists} on collision. When omitted and the client
         * retries automatically (the default), it generates a UUIDv7 before
         * sending so a retry can't create the task twice; otherwise the server
         * generates one.
         */
        public Builder taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }

        /** Absolute http(s) target URL. Exclusive with {@link #path}. */
        public Builder url(String url) {
            this.url = url;
            return this;
        }

        /** Path resolved against the queue's {@code target.base_url}. Exclusive with {@link #url}. */
        public Builder path(String path) {
            this.path = path;
            return this;
        }

        /** HTTP method (GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS). Default POST. */
        public Builder method(String method) {
            this.method = method;
            return this;
        }

        /** Replaces all task headers. */
        public Builder headers(Map<String, String> headers) {
            this.headers = headers == null ? null : new LinkedHashMap<>(headers);
            return this;
        }

        /** Adds a single task header. */
        public Builder header(String name, String value) {
            if (this.headers == null) {
                this.headers = new LinkedHashMap<>();
            }
            this.headers.put(name, value);
            return this;
        }

        /**
         * Raw request body (sent base64-encoded as {@code body_base64}).
         * Exclusive with {@link #jsonBody}. POST/PUT/PATCH only.
         */
        public Builder body(byte[] body) {
            this.bodyBase64 = body == null ? null : Base64.getEncoder().encodeToString(body);
            return this;
        }

        /**
         * Request body sent as {@code json_body} and delivered with
         * {@code Content-Type: application/json}. Accepts any value Jackson can
         * serialize: your own POJOs, records and enums, {@code Map}s, lists, or
         * a {@link JsonNode}. Jackson annotations on your classes
         * ({@code @JsonProperty}, {@code @JsonInclude}, ...) are honoured, null
         * fields are kept, and {@code java.time} values are written as ISO-8601
         * strings. Jackson modules on the classpath (Kotlin, JDK 8, ...) are
         * picked up automatically. Exclusive with {@link #body}.
         */
        public Builder jsonBody(Object jsonBody) {
            return jsonBody(jsonBody, Json.BODY_MAPPER);
        }

        /**
         * Like {@link #jsonBody(Object)}, but serialized with your own
         * {@link ObjectMapper} (e.g. the one your app is configured with, so
         * the receiver gets exactly the JSON it expects).
         */
        public Builder jsonBody(Object jsonBody, ObjectMapper mapper) {
            this.jsonBody = jsonBody;
            this.jsonMapper = mapper == null ? Json.BODY_MAPPER : mapper;
            this.hasJsonBody = true;
            return this;
        }

        /** Absolute dispatch time. Exclusive with {@link #delaySeconds}. Default = now. */
        public Builder scheduleTime(Instant scheduleTime) {
            this.scheduleTime = scheduleTime;
            return this;
        }

        /** Dispatch delay from now, in seconds. Exclusive with {@link #scheduleTime}. */
        public Builder delaySeconds(double delaySeconds) {
            this.delaySeconds = delaySeconds;
            return this;
        }

        /** Per-attempt HTTP timeout, 15-1800 seconds (default 600). */
        public Builder dispatchDeadlineSeconds(double dispatchDeadlineSeconds) {
            this.dispatchDeadlineSeconds = dispatchDeadlineSeconds;
            return this;
        }

        /**
         * If the task hasn't started a delivery by this time it is never
         * delivered: it ends as {@code expired} (and goes to the dead-letter
         * queue, if the queue has one). Must be in the future and after the
         * scheduled time. Exclusive with {@link #expireAfterSeconds}.
         */
        public Builder expiresAt(Instant expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        /** Expiry as seconds from task creation. Exclusive with {@link #expiresAt}. */
        public Builder expireAfterSeconds(double expireAfterSeconds) {
            this.expireAfterSeconds = expireAfterSeconds;
            return this;
        }

        /** Per-task retry override (any subset of fields) of the queue's retry config. */
        public Builder retry(RetryConfig retry) {
            this.retry = retry;
            return this;
        }

        /**
         * Create the queue from this config if it doesn't exist yet. An
         * existing queue is used unchanged: the config is never applied to it.
         * An empty {@code new QueueConfig()} creates the queue with server
         * defaults. For {@link Pushq#createTasks(String, java.util.List, QueueConfig)}
         * pass the config there instead.
         */
        public Builder createQueue(QueueConfig createQueue) {
            this.createQueue = createQueue;
            return this;
        }

        public TaskCreate build() {
            if (url != null && path != null) {
                throw new IllegalStateException("TaskCreate: set either url or path, not both");
            }
            if (bodyBase64 != null && hasJsonBody) {
                throw new IllegalStateException("TaskCreate: set either body or jsonBody, not both");
            }
            if (scheduleTime != null && delaySeconds != null) {
                throw new IllegalStateException("TaskCreate: set either scheduleTime or delaySeconds, not both");
            }
            if (expiresAt != null && expireAfterSeconds != null) {
                throw new IllegalStateException("TaskCreate: set either expiresAt or expireAfterSeconds, not both");
            }
            return new TaskCreate(this);
        }
    }
}
