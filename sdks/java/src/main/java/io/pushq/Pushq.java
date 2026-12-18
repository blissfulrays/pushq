package io.pushq;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Client for the pushq HTTP API.
 *
 * <pre>{@code
 * Pushq client = Pushq.builder()
 *     .apiKey("my-key")                 // hosted API by default
 *     .baseUrl("http://localhost:8080") // or your self-hosted server
 *     .timeout(Duration.ofSeconds(10))
 *     .build();
 * }</pre>
 *
 * <p>All methods are synchronous and thread-safe. Non-2xx responses raise
 * {@link PushqException} (unchecked) carrying the HTTP status and the RFC 9457
 * problem+json {@code code}/{@code detail}.
 *
 * <p>Failures that are pushq's or the network's fault (connection errors,
 * timeouts, 502/503/504, 429, and 500 on calls that are safe to repeat) are
 * retried automatically with exponential backoff for up to 30 seconds; see
 * {@link RetryPolicy} and {@link Builder#retry(RetryPolicy)}. While retries
 * are enabled, tasks created without an ID get a client-generated UUIDv7, so a
 * retried create never enqueues the task twice. Interrupting the calling thread stops retrying.
 *
 * <p>With a {@link Fallback} configured ({@link Builder#fallback}),
 * {@link #enqueue} saves tasks it cannot create because pushq is unreachable
 * or failing, and sends them later. Such a client runs a background daemon
 * thread; {@link #close()} stops it. Closing a client without a fallback does
 * nothing.
 */
public final class Pushq implements AutoCloseable {

    static final String VERSION = "1.0.0";

    /** The hosted pushq API, used when no base URL is set. */
    public static final String DEFAULT_BASE_URL = "https://api.pushqueue.dev";

    private final String baseUrl;
    private final String apiKey;
    private final Duration timeout;
    private final HttpClient http;
    private final RetryPolicy retry;
    private final FallbackFlusher fallback;

    private Pushq(Builder b) {
        String url = b.baseUrl == null || b.baseUrl.trim().isEmpty() ? DEFAULT_BASE_URL : b.baseUrl.trim();
        while (url.endsWith("/")) {
            url = url.substring(0, url.length() - 1);
        }
        this.baseUrl = url;
        this.apiKey = b.apiKey;
        this.timeout = b.timeout;
        this.retry = b.retry;
        this.http = b.httpClient != null ? b.httpClient : HttpClient.newBuilder()
                .connectTimeout(b.timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.fallback = b.fallback == null ? null : new FallbackFlusher(this, b.fallback);
        if (this.fallback != null) {
            this.fallback.start();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The server this client talks to, without a trailing slash. */
    public String getBaseUrl() {
        return baseUrl;
    }

    /** The automatic retry policy in use ({@link RetryPolicy#NONE} when disabled). */
    public RetryPolicy getRetryPolicy() {
        return retry;
    }

    // ------------------------------------------------------------------ queues

    /**
     * Create or replace a queue's configuration (idempotent).
     * {@code PUT /v1/queues/{name}}. Never changes the queue's run state.
     */
    public Queue upsertQueue(String name, QueueConfig config) {
        return sendJson("PUT", queuePath(name), config == null ? new QueueConfig() : config, Queue.class);
    }

    /**
     * Create a queue; fails with {@code already_exists} (409) if it exists.
     * {@code POST /v1/queues}. If a retried attempt gets 409, an earlier
     * attempt created the queue, and that queue is returned.
     */
    public Queue createQueue(String name, QueueConfig config) {
        Objects.requireNonNull(name, "name is required");
        ObjectNode body = config == null
                ? Json.MAPPER.createObjectNode()
                : (ObjectNode) Json.MAPPER.valueToTree(config);
        body.put("name", name);
        Exchange ex = exchange(jsonRequest("POST", "/v1/queues", body), RetryMode.SAFE);
        if (ex.retried() && ex.status() == 409) {
            PushqException conflict = toException(ex.response);
            if (conflict.isCode("already_exists")) {
                try {
                    return getQueue(name);
                } catch (PushqException e) {
                    throw conflict;
                }
            }
        }
        return parse(ex, Queue.class);
    }

    /** {@code GET /v1/queues/{name}}. */
    public Queue getQueue(String name) {
        return send("GET", queuePath(name), Queue.class);
    }

    /**
     * Update only the provided fields (can also set state and set or clear a
     * rate limit override). {@code PATCH /v1/queues/{name}}.
     */
    public Queue patchQueue(String name, QueuePatch patch) {
        QueuePatch p = patch == null ? new QueuePatch() : patch;
        ObjectNode body = (ObjectNode) Json.MAPPER.valueToTree(p);
        if (p.isClearRateLimitOverride()) {
            // The mapper omits nulls, so the clearing null is added explicitly.
            body.putNull("rate_limit_override");
        }
        return sendJson("PATCH", queuePath(name), body, Queue.class);
    }

    /** List queues (admin). {@code GET /v1/queues}. */
    public QueuePage listQueues(ListQueuesParams params) {
        StringBuilder query = new StringBuilder();
        if (params != null) {
            addQuery(query, "name_prefix", params.getNamePrefix());
            addQuery(query, "page_size", params.getPageSize());
            addQuery(query, "page_token", params.getPageToken());
            addQuery(query, "state", params.getState());
            if (Boolean.TRUE.equals(params.getTaskCounts())) {
                addQuery(query, "task_counts", "true");
            }
        }
        return send("GET", "/v1/queues" + query, QueuePage.class);
    }

    /** List queues with default parameters. */
    public QueuePage listQueues() {
        return listQueues(null);
    }

    /** How many queues are in each run state. {@code GET /v1/queues:count}. */
    public QueueCounts countQueues() {
        return countQueues(null);
    }

    /** Like {@link #countQueues()}, counting only queues whose name starts with {@code namePrefix}. */
    public QueueCounts countQueues(String namePrefix) {
        StringBuilder query = new StringBuilder();
        addQuery(query, "name_prefix", namePrefix);
        return send("GET", "/v1/queues:count" + query, QueueCounts.class);
    }

    /**
     * Delete a queue and all its tasks (admin). {@code DELETE /v1/queues/{name}}.
     * A 404 on a retried attempt counts as success.
     */
    public void deleteQueue(String name) {
        sendDelete(queuePath(name));
    }

    /** Stop dispatching; task creation still allowed. {@code POST /v1/queues/{name}:pause}. */
    public Queue pauseQueue(String name) {
        return send("POST", queuePath(name) + ":pause", Queue.class);
    }

    /** Resume dispatching. {@code POST /v1/queues/{name}:resume}. */
    public Queue resumeQueue(String name) {
        return send("POST", queuePath(name) + ":resume", Queue.class);
    }

    /**
     * Delete all tasks created up to now (exact watermark, includes in-flight).
     * {@code POST /v1/queues/{name}:purge}. Retried only when the request
     * never reached the server (or got 429), since a repeat would also purge
     * tasks created in between.
     */
    public Queue purgeQueue(String name) {
        return parse(exchange(request("POST", queuePath(name) + ":purge"), RetryMode.NOT_SENT_ONLY), Queue.class);
    }

    /** Live counts and recent dispatch/error rates. {@code GET /v1/queues/{name}/stats}. */
    public QueueStats queueStats(String name) {
        return queueStats(name, null);
    }

    /** Queue stats scoped to task IDs starting with {@code idPrefix}. */
    public QueueStats queueStats(String name, String idPrefix) {
        StringBuilder query = new StringBuilder();
        addQuery(query, "id_prefix", idPrefix);
        return send("GET", queuePath(name) + "/stats" + query, QueueStats.class);
    }

    // ------------------------------------------------------------------- tasks

    /**
     * Enqueue a task. {@code POST /v1/queues/{queue}/tasks}.
     *
     * <p>With retries enabled, a task without an ID is sent with a
     * client-generated UUIDv7 (visible in the returned task; {@code task}
     * itself is not modified), so retries are idempotent: if a retry gets 409
     * {@code already_exists} after an earlier attempt may have reached the
     * server, that attempt created it and the task is returned. Any other 409
     * is thrown as usual. With retries disabled the server assigns the ID.
     */
    public Task createTask(String queue, TaskCreate task) {
        Objects.requireNonNull(task, "task is required");
        return createTask(queue, retry.isEnabled() ? task.withGeneratedId() : task, null);
    }

    private Task createTask(String queue, TaskCreate toSend, Track track) {
        Exchange ex = exchange(jsonRequest("POST", queuePath(queue) + "/tasks", toSend), RetryMode.SAFE, track);
        if (ex.retried() && ex.status() == 409) {
            PushqException conflict = toException(ex.response);
            if (conflict.isCode("already_exists")) {
                try {
                    return getTask(queue, toSend.getTaskId());
                } catch (PushqException e) {
                    throw conflict;
                }
            }
        }
        return parse(ex, Task.class);
    }

    /**
     * Enqueue up to 500 tasks in one call (non-atomic; per-item results in
     * request order). {@code POST /v1/queues/{queue}/tasks:batch}.
     */
    public List<BatchResult> createTasks(String queue, List<TaskCreate> tasks) {
        return createTasks(queue, tasks, null);
    }

    /**
     * Like {@link #createTasks(String, List)}, creating the queue from
     * {@code createQueue} first if it doesn't exist (an existing queue is used
     * unchanged). Null means don't create.
     *
     * <p>With retries enabled, tasks without an ID are sent with a
     * client-generated UUIDv7 (the list and its tasks are not modified). If
     * the whole request is retried after an attempt that may have reached the
     * server, items that then fail with {@code already_exists} were created by
     * that attempt and are returned as created tasks (only the first item of
     * any duplicated ID).
     */
    public List<BatchResult> createTasks(String queue, List<TaskCreate> tasks, QueueConfig createQueue) {
        Objects.requireNonNull(tasks, "tasks is required");
        List<TaskCreate> toSend = new ArrayList<>(tasks.size());
        for (TaskCreate t : tasks) {
            if (t != null && t.getCreateQueue() != null) {
                throw new IllegalArgumentException(
                        "pushq: pass createQueue to createTasks, not on a task");
            }
            toSend.add(t == null || !retry.isEnabled() ? t : t.withGeneratedId());
        }
        return createTasks(queue, toSend, createQueue, null);
    }

    private List<BatchResult> createTasks(String queue, List<TaskCreate> toSend, QueueConfig createQueue,
                                          Track track) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("tasks", toSend);
        if (createQueue != null) {
            body.put("create_queue", createQueue);
        }
        Exchange ex = exchange(jsonRequest("POST", queuePath(queue) + "/tasks:batch", body), RetryMode.SAFE, track);
        JsonNode root = parse(ex, JsonNode.class);
        JsonNode results = root == null ? null : root.get("results");
        if (results == null || results.isNull()) {
            return Collections.emptyList();
        }
        List<BatchResult> out = Json.MAPPER.convertValue(results, new TypeReference<List<BatchResult>>() {
        });
        if (ex.retried()) {
            // Only the first occurrence of an id can be ours; a later duplicate
            // in the same batch is a genuine conflict.
            Map<String, Integer> firstIndex = new HashMap<>();
            for (int i = 0; i < toSend.size(); i++) {
                TaskCreate t = toSend.get(i);
                if (t != null && t.getTaskId() != null) {
                    firstIndex.putIfAbsent(t.getTaskId(), i);
                }
            }
            for (int i = 0; i < out.size(); i++) {
                BatchResult r = out.get(i);
                if (r == null || r.getError() == null || !"already_exists".equals(r.getError().getCode())) {
                    continue;
                }
                int idx = r.getIndex();
                TaskCreate sent = idx >= 0 && idx < toSend.size() ? toSend.get(idx) : null;
                if (sent == null || sent.getTaskId() == null
                        || firstIndex.get(sent.getTaskId()) != idx) {
                    continue;
                }
                try {
                    out.set(i, new BatchResult(idx, getTask(queue, sent.getTaskId())));
                } catch (PushqException e) {
                    // Keep the already_exists error.
                }
            }
        }
        return out;
    }

    // ---------------------------------------------------------------- fallback

    /**
     * Like {@link #createTask}, but if pushq is unreachable or failing (a
     * connection error or timeout, 429, 500, 502, 503 or 504 once the
     * automatic retries are spent) and a {@link Fallback} is configured, the
     * task is saved to the fallback store and sent later: the result is then
     * {@link EnqueueResult.Status#DEFERRED} instead of an exception. Any other
     * error (400, 401, 404, 409, invalid input, interruption) is thrown as by
     * {@code createTask} and nothing is saved.
     *
     * <p>A task without an ID always gets a client-generated UUIDv7 (even with
     * retries disabled), so a later send can never create it twice; the ID is
     * in the result either way. A relative {@code delaySeconds} /
     * {@code expireAfterSeconds} is saved as the absolute time it meant when
     * this call started.
     *
     * <p>If saving fails (store error, {@link StoreFullException}) the
     * original {@link PushqException} is thrown with the store error attached
     * as suppressed, and the store error goes to {@code onError}. Without a
     * fallback configured this behaves like {@code createTask}.
     */
    public EnqueueResult enqueue(String queue, TaskCreate task) {
        Objects.requireNonNull(task, "task is required");
        Objects.requireNonNull(queue, "queue name is required");
        TaskCreate toSend = task.withGeneratedId();
        Instant firstAttempt = Instant.now();
        Track track = new Track();
        try {
            return EnqueueResult.created(createTask(queue, toSend, track), toSend.getTaskId());
        } catch (PushqException e) {
            if (fallback == null || !track.deferrable(e)) {
                throw e;
            }
            return fallback.defer(queue, toSend, null, firstAttempt, track.mayHaveReached, track.attempts, e,
                    false, null);
        }
    }

    /** Like {@link #enqueueTasks(String, List, QueueConfig)} without creating the queue. */
    public List<EnqueueResult> enqueueTasks(String queue, List<TaskCreate> tasks) {
        return enqueueTasks(queue, tasks, null);
    }

    /**
     * Batch version of {@link #enqueue}: one {@code tasks:batch} request,
     * results in request order. If the whole request fails in a deferrable
     * way, every task is saved as its own record ({@code createQueue}
     * included) and returned as deferred. Items pushq answers with the
     * per-item code {@code internal} are saved and returned as deferred too;
     * other per-item errors come back as {@link EnqueueResult.Status#ERROR}
     * and are not saved. Non-deferrable whole-request errors are thrown.
     *
     * <p>If saving fails during a whole-request deferral, the records this
     * call already saved are deleted again and the original error is thrown
     * (store error attached as suppressed): an exception means nothing was
     * deferred. An {@code internal} item that cannot be saved is returned as
     * {@code ERROR} with {@link EnqueueResult#getError()} set.
     */
    public List<EnqueueResult> enqueueTasks(String queue, List<TaskCreate> tasks, QueueConfig createQueue) {
        Objects.requireNonNull(tasks, "tasks is required");
        Objects.requireNonNull(queue, "queue name is required");
        List<TaskCreate> toSend = new ArrayList<>(tasks.size());
        for (TaskCreate t : tasks) {
            Objects.requireNonNull(t, "tasks must not contain null");
            if (t.getCreateQueue() != null) {
                throw new IllegalArgumentException(
                        "pushq: pass createQueue to enqueueTasks, not on a task");
            }
            toSend.add(t.withGeneratedId());
        }
        Instant firstAttempt = Instant.now();
        Track track = new Track();
        List<BatchResult> results;
        try {
            results = createTasks(queue, toSend, createQueue, track);
        } catch (PushqException e) {
            if (fallback == null || !track.deferrable(e)) {
                throw e;
            }
            return fallback.deferAll(queue, toSend, createQueue, firstAttempt, track.mayHaveReached,
                    track.attempts, e);
        }
        EnqueueResult[] out = new EnqueueResult[toSend.size()];
        for (BatchResult r : results) {
            int idx = r == null ? -1 : r.getIndex();
            if (idx < 0 || idx >= out.length) {
                continue;
            }
            String id = toSend.get(idx).getTaskId();
            BatchResult.Error err = r.getError();
            if (err == null) {
                out[idx] = EnqueueResult.created(r.getTask(), id);
            } else if (fallback != null && "internal".equals(err.getCode())) {
                PushqException cause = new PushqException(500, err.getCode(), err.getDetail());
                out[idx] = fallback.defer(queue, toSend.get(idx), createQueue, firstAttempt, true,
                        track.attempts, cause, true, err);
            } else {
                out[idx] = EnqueueResult.failed(id, err, null);
            }
        }
        for (int i = 0; i < out.length; i++) {
            if (out[i] == null) {
                out[i] = EnqueueResult.failed(toSend.get(i).getTaskId(), null,
                        new PushqException("pushq: no result for batch item " + i, null));
            }
        }
        return Arrays.asList(out);
    }

    /**
     * Send what is in the fallback store now (one pass; see {@link Fallback}).
     * Safe to call while the background thread is flushing: passes in one
     * client run one at a time, and store claims keep clients from sending
     * the same record at once. Returns an empty report without a fallback.
     */
    public FlushReport flush() {
        return fallback == null ? new FlushReport(0, 0, 0, 0, false) : fallback.flush(false);
    }

    /**
     * The number of tasks in the fallback store (0 without a fallback).
     *
     * @throws UncheckedIOException if the store cannot be listed
     */
    public int pendingCount() {
        if (fallback == null) {
            return 0;
        }
        try {
            return fallback.store().list().size();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Stop the fallback's background thread: a record being sent is
     * finished, no new one is started. Tasks still in the store stay there
     * for the next client (or {@link #flush()}, which still works). Idempotent.
     */
    @Override
    public void close() {
        if (fallback != null) {
            fallback.close();
        }
    }

    /** Get a task (basic view). {@code GET /v1/queues/{queue}/tasks/{id}}. */
    public Task getTask(String queue, String taskId) {
        return send("GET", taskPath(queue, taskId), Task.class);
    }

    /** Get a task with {@code view=full} (includes {@code body_base64}). */
    public Task getTaskFull(String queue, String taskId) {
        return send("GET", taskPath(queue, taskId) + "?view=full", Task.class);
    }

    /** List tasks, newest first. {@code GET /v1/queues/{queue}/tasks}. */
    public TaskPage listTasks(String queue, ListTasksParams params) {
        StringBuilder query = new StringBuilder();
        if (params != null) {
            addQuery(query, "state", params.getState());
            addQuery(query, "id_prefix", params.getIdPrefix());
            addQuery(query, "view", params.getView());
            addQuery(query, "page_size", params.getPageSize());
            addQuery(query, "page_token", params.getPageToken());
        }
        return send("GET", queuePath(queue) + "/tasks" + query, TaskPage.class);
    }

    /** List tasks with default parameters. */
    public TaskPage listTasks(String queue) {
        return listTasks(queue, null);
    }

    /**
     * Delete a task; its ID stays reserved for the dedup window.
     * {@code DELETE /v1/queues/{queue}/tasks/{id}}. A 404 on a retried
     * attempt counts as success.
     */
    public void deleteTask(String queue, String taskId) {
        sendDelete(taskPath(queue, taskId));
    }

    /**
     * Force immediate dispatch, bypassing rate limits and PAUSED state.
     * {@code POST /v1/queues/{queue}/tasks/{id}:run}. Retried only when the
     * request never reached the server (or got 429), so it never runs twice.
     */
    public Task runTask(String queue, String taskId) {
        return parse(exchange(request("POST", taskPath(queue, taskId) + ":run"), RetryMode.NOT_SENT_ONLY),
                Task.class);
    }

    /** Attempt history, newest first. {@code GET /v1/queues/{queue}/tasks/{id}/attempts}. */
    public List<Attempt> listAttempts(String queue, String taskId) {
        JsonNode root = send("GET", taskPath(queue, taskId) + "/attempts", JsonNode.class);
        JsonNode attempts = root == null ? null : root.get("attempts");
        if (attempts == null || attempts.isNull()) {
            return Collections.emptyList();
        }
        return Json.MAPPER.convertValue(attempts, new TypeReference<List<Attempt>>() {
        });
    }

    // ---------------------------------------------------------------- plumbing

    String queuePath(String name) {
        Objects.requireNonNull(name, "queue name is required");
        return "/v1/queues/" + encodeSegment(name);
    }

    String taskPath(String queue, String taskId) {
        Objects.requireNonNull(taskId, "task id is required");
        return queuePath(queue) + "/tasks/" + encodeSegment(taskId);
    }

    /**
     * Which failures a call may be retried on. Every call retries on 429 and
     * on failures where the request definitely never reached the server.
     */
    enum RetryMode {
        /** Repeating the call is harmless: also retry timeouts, resets, 500/502/503/504. */
        SAFE,
        /** Repeating could act twice (purge, run): only "never sent" failures and 429. */
        NOT_SENT_ONLY
    }

    /** The final response of a call and whether an earlier attempt may have done the work. */
    private static final class Exchange {
        final HttpResponse<byte[]> response;
        final boolean earlierMayHaveReached;

        Exchange(HttpResponse<byte[]> response, boolean earlierMayHaveReached) {
            this.response = response;
            this.earlierMayHaveReached = earlierMayHaveReached;
        }

        /**
         * True if an earlier attempt could have reached the server (it failed
         * with something other than connection refused, DNS failure or 429),
         * so a 409/404 now may be that attempt's doing rather than genuine.
         */
        boolean retried() {
            return earlierMayHaveReached;
        }

        int status() {
            return response.statusCode();
        }
    }

    /**
     * What happened across the attempts of one call, for {@link #enqueue}'s
     * decision whether to defer and its record's {@code may_have_applied}.
     */
    static final class Track {
        /** Any attempt, the final one included, could have reached the server. */
        boolean mayHaveReached;
        /** The call ended with a transport failure (connection error, timeout). */
        boolean transportFailure;
        /** HTTP attempts made. */
        int attempts;

        /**
         * Whether {@code e}, thrown by the tracked call, is retryable-class:
         * transport failure, 429, 500, 502, 503 or 504.
         */
        boolean deferrable(PushqException e) {
            if (transportFailure) {
                return true;
            }
            int s = e.getStatus();
            return s == 429 || s == 500 || s == 502 || s == 503 || s == 504;
        }
    }

    /** One attempt, no retries (the fallback flusher retries on its own schedule). */
    HttpResponse<byte[]> sendOnce(String method, String pathAndQuery, byte[] jsonBody)
            throws IOException, InterruptedException {
        HttpRequest.Builder rb = requestBuilder(pathAndQuery);
        if (jsonBody != null) {
            rb.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofByteArray(jsonBody));
        } else {
            rb.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(rb.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    /** The exact JSON body {@code POST .../tasks} gets for {@code task}, with {@code createQueue} added. */
    static ObjectNode taskRequestBody(TaskCreate task, QueueConfig createQueue) {
        try {
            ObjectNode node = (ObjectNode) Json.MAPPER.readTree(Json.MAPPER.writeValueAsBytes(task));
            if (createQueue != null) {
                node.set("create_queue", Json.MAPPER.valueToTree(createQueue));
            }
            return node;
        } catch (IOException e) {
            throw new PushqException("failed to serialize request body: " + e.getMessage(), e);
        }
    }

    Duration timeout() {
        return timeout;
    }

    /** For tests: whether the fallback's background thread (if any) has stopped. */
    boolean isFlusherStopped() {
        return fallback == null || fallback.isTerminated();
    }

    private HttpRequest request(String method, String pathAndQuery) {
        return requestBuilder(pathAndQuery)
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build();
    }

    private HttpRequest jsonRequest(String method, String pathAndQuery, Object body) {
        byte[] json;
        try {
            json = Json.MAPPER.writeValueAsBytes(body);
        } catch (IOException e) {
            throw new PushqException("failed to serialize request body: " + e.getMessage(), e);
        }
        // The buffered byte array publisher can be resent on every retry.
        return requestBuilder(pathAndQuery)
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofByteArray(json))
                .build();
    }

    private <T> T send(String method, String pathAndQuery, Class<T> responseType) {
        return parse(exchange(request(method, pathAndQuery), RetryMode.SAFE), responseType);
    }

    private <T> T sendJson(String method, String pathAndQuery, Object body, Class<T> responseType) {
        return parse(exchange(jsonRequest(method, pathAndQuery, body), RetryMode.SAFE), responseType);
    }

    /** A DELETE that counts 404 on a retry as success (an earlier attempt deleted it). */
    private void sendDelete(String pathAndQuery) {
        Exchange ex = exchange(request("DELETE", pathAndQuery), RetryMode.SAFE);
        if (ex.retried() && ex.status() == 404) {
            return;
        }
        checkOk(ex.response);
    }

    private HttpRequest.Builder requestBuilder(String pathAndQuery) {
        // Build the URI from the raw string so path colons (":pause", ":run",
        // "tasks:batch", ...) are never percent-encoded.
        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + pathAndQuery))
                .timeout(timeout)
                .header("Accept", "application/json")
                .header("User-Agent", "pushq-java/" + VERSION);
        if (apiKey != null && !apiKey.isEmpty()) {
            rb.header("Authorization", "Bearer " + apiKey);
        }
        return rb;
    }

    private static <T> T parse(Exchange ex, Class<T> responseType) {
        checkOk(ex.response);
        byte[] body = ex.response.body();
        if (body == null || body.length == 0) {
            return null;
        }
        try {
            return Json.MAPPER.readValue(body, responseType);
        } catch (IOException e) {
            throw new PushqException("failed to parse response body: " + e.getMessage(), e);
        }
    }

    /**
     * Sends {@code req}, retrying per the client's {@link RetryPolicy} and
     * {@code mode}. Returns the final response whatever its status; throws
     * {@link PushqException} for a transport failure that is not retried
     * (or the last one once the budget is spent) and on interruption.
     */
    private Exchange exchange(HttpRequest req, RetryMode mode) {
        return exchange(req, mode, null);
    }

    private Exchange exchange(HttpRequest req, RetryMode mode, Track track) {
        Track t = track != null ? track : new Track();
        long start = System.nanoTime();
        long budget = retry.isEnabled() ? retry.getMaxElapsed().toNanos() : 0;
        boolean mayHaveReached = false;
        for (int attempt = 1; ; attempt++) {
            HttpResponse<byte[]> resp = null;
            IOException failure = null;
            t.attempts++;
            try {
                resp = http.send(req, HttpResponse.BodyHandlers.ofByteArray());
            } catch (IOException e) {
                failure = e;
            } catch (InterruptedException e) {
                throw interrupted(req, e);
            }

            long delay;
            if (failure != null) {
                if (mode != RetryMode.SAFE && !definitelyNotSent(failure)) {
                    throw transportFailure(req, failure, t, mayHaveReached);
                }
                delay = backoffNanos(attempt - 1);
            } else {
                int status = resp.statusCode();
                if (!retryableStatus(status, mode)) {
                    return finalResponse(resp, t, mayHaveReached);
                }
                Long retryAfter = status == 429 || status == 503 ? retryAfterNanos(resp) : null;
                delay = retryAfter != null ? retryAfter : backoffNanos(attempt - 1);
            }

            long elapsed = System.nanoTime() - start;
            if (budget <= 0 || elapsed + delay > budget) {
                if (failure != null) {
                    throw transportFailure(req, failure, t, mayHaveReached);
                }
                return finalResponse(resp, t, mayHaveReached);
            }
            if (failure != null ? !definitelyNotSent(failure) : resp.statusCode() != 429) {
                mayHaveReached = true;
            }
            try {
                TimeUnit.NANOSECONDS.sleep(delay);
            } catch (InterruptedException e) {
                throw interrupted(req, e);
            }
        }
    }

    private static Exchange finalResponse(HttpResponse<byte[]> resp, Track t, boolean earlierMayHaveReached) {
        int s = resp.statusCode();
        t.mayHaveReached = earlierMayHaveReached || s == 500 || s == 502 || s == 503 || s == 504;
        return new Exchange(resp, earlierMayHaveReached);
    }

    private static PushqException transportFailure(HttpRequest req, IOException e, Track t,
                                                   boolean earlierMayHaveReached) {
        t.transportFailure = true;
        t.mayHaveReached = earlierMayHaveReached || !definitelyNotSent(e);
        return transportFailure(req, e);
    }

    private static boolean retryableStatus(int status, RetryMode mode) {
        if (status == 429) {
            return true; // rejected before doing anything, so always safe to resend
        }
        return mode == RetryMode.SAFE && (status == 500 || status == 502 || status == 503 || status == 504);
    }

    /** Connection refused or DNS failure: the request never reached the server. */
    static boolean definitelyNotSent(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ConnectException
                    || t instanceof UnknownHostException
                    || t instanceof UnresolvedAddressException) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    /** Full jitter: random in [0, min(maxDelay, initialDelay * 2^retryIndex)]. */
    private long backoffNanos(int retryIndex) {
        double cap = Math.min((double) retry.getMaxDelay().toNanos(),
                retry.getInitialDelay().toNanos() * Math.pow(2, Math.min(retryIndex, 62)));
        long bound = (long) cap;
        return bound <= 0 ? 0 : ThreadLocalRandom.current().nextLong(bound + 1);
    }

    /** {@code Retry-After} as delta-seconds or an HTTP date, or null if absent/unparseable. */
    static Long retryAfterNanos(HttpResponse<?> resp) {
        return resp.headers().firstValue("Retry-After").map(Pushq::parseRetryAfter).orElse(null);
    }

    static Long parseRetryAfter(String value) {
        String v = value.trim();
        if (v.isEmpty()) {
            return null;
        }
        try {
            double seconds = Double.parseDouble(v);
            if (seconds < 0 || Double.isNaN(seconds) || Double.isInfinite(seconds)) {
                return null;
            }
            return (long) Math.min(seconds * 1e9, (double) Long.MAX_VALUE / 2);
        } catch (NumberFormatException notSeconds) {
            // Fall through to the HTTP-date form.
        }
        try {
            Instant at = ZonedDateTime.parse(v, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            return Math.max(0, Duration.between(Instant.now(), at).toNanos());
        } catch (DateTimeParseException | ArithmeticException e) {
            return null;
        }
    }

    private static PushqException transportFailure(HttpRequest req, IOException e) {
        return new PushqException("request to " + req.uri() + " failed: " + e.getMessage(), e);
    }

    private static PushqException interrupted(HttpRequest req, InterruptedException e) {
        Thread.currentThread().interrupt();
        return new PushqException("request to " + req.uri() + " interrupted", e);
    }

    private static void checkOk(HttpResponse<byte[]> resp) {
        PushqException e = toException(resp);
        if (e != null) {
            throw e;
        }
    }

    /** The error for a non-2xx response, or null for 2xx. */
    static PushqException toException(HttpResponse<byte[]> resp) {
        int status = resp.statusCode();
        if (status / 100 == 2) {
            return null;
        }
        String code = null;
        String detail = null;
        String raw = resp.body() == null ? "" : new String(resp.body(), StandardCharsets.UTF_8);
        try {
            JsonNode node = Json.MAPPER.readTree(raw);
            if (node != null && node.isObject()) {
                if (node.hasNonNull("code")) {
                    code = node.get("code").asText();
                }
                if (node.hasNonNull("detail")) {
                    detail = node.get("detail").asText();
                } else if (node.hasNonNull("title")) {
                    detail = node.get("title").asText();
                }
            }
        } catch (IOException ignored) {
            // Not JSON; fall through to the raw body.
        }
        if (code == null || code.isEmpty()) {
            // Not a pushq problem+json body (a proxy, load balancer, ...).
            code = "internal";
        }
        if (detail == null && !raw.isEmpty()) {
            detail = raw.length() > 1000 ? raw.substring(0, 1000) : raw;
        }
        return new PushqException(status, code, detail);
    }

    private static void addQuery(StringBuilder query, String name, Object value) {
        if (value == null) {
            return;
        }
        query.append(query.length() == 0 ? '?' : '&')
                .append(name)
                .append('=')
                .append(URLEncoder.encode(String.valueOf(value), StandardCharsets.UTF_8).replace("+", "%20"));
    }

    /**
     * Percent-encodes a single path segment (RFC 3986 unreserved characters are
     * kept). Queue names and task IDs are alphanumeric plus {@code -_} so this
     * is normally a no-op, but it keeps malformed input from corrupting the URL.
     */
    private static String encodeSegment(String segment) {
        StringBuilder sb = new StringBuilder(segment.length());
        byte[] bytes = segment.getBytes(StandardCharsets.UTF_8);
        for (byte b : bytes) {
            char c = (char) (b & 0xFF);
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
                    || c == '-' || c == '_' || c == '.' || c == '~') {
                sb.append(c);
            } else {
                sb.append('%').append(String.format("%02X", b & 0xFF));
            }
        }
        return sb.toString();
    }

    /** Builder for {@link Pushq}. */
    public static final class Builder {
        private String baseUrl;
        private String apiKey;
        private Duration timeout = Duration.ofSeconds(30);
        private RetryPolicy retry = RetryPolicy.DEFAULT;
        private HttpClient httpClient;
        private Fallback fallback;

        private Builder() {
        }

        /**
         * Server base URL, e.g. {@code http://localhost:8080} when self-hosting.
         * Defaults to the hosted API, {@link Pushq#DEFAULT_BASE_URL}.
         */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /** API key sent as {@code Authorization: Bearer <key>}. Omit for dev mode. */
        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        /**
         * Per-attempt request timeout (default 30s), also the connect timeout
         * of the default HTTP client. A timed-out attempt may be retried.
         */
        public Builder timeout(Duration timeout) {
            this.timeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        /**
         * Automatic retry policy (default {@link RetryPolicy#DEFAULT}: retry
         * for up to 30s). Pass {@link RetryPolicy#NONE} or call
         * {@link #noRetry()} to make every call a single attempt.
         */
        public Builder retry(RetryPolicy retry) {
            this.retry = Objects.requireNonNull(retry, "retry");
            return this;
        }

        /** Disable automatic retries: same as {@code retry(RetryPolicy.NONE)}. */
        public Builder noRetry() {
            this.retry = RetryPolicy.NONE;
            return this;
        }

        /**
         * Use your own {@link HttpClient} (proxy, SSL context, executor, ...).
         * Its connect timeout and redirect policy apply; {@link #timeout} is
         * still set on every request. Null restores the default client.
         */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /**
         * Save tasks {@link Pushq#enqueue} cannot create while pushq is down
         * and send them later (off by default). Null disables it.
         */
        public Builder fallback(Fallback fallback) {
            this.fallback = fallback;
            return this;
        }

        public Pushq build() {
            return new Pushq(this);
        }
    }
}
