package io.pushq;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Client tests against a JDK built-in {@link HttpServer} stub. */
class PushqClientTest {

    /** What the stub captured about the last request. */
    static final class Recorded {
        volatile String method;
        volatile URI uri;
        volatile String authorization;
        volatile String contentType;
        volatile byte[] body = new byte[0];
    }

    /** Canned response the stub should return. */
    static final class Canned {
        final int status;
        final String contentType;
        final String body;

        Canned(int status, String contentType, String body) {
            this.status = status;
            this.contentType = contentType;
            this.body = body;
        }
    }

    private static HttpServer server;
    private static Pushq client;
    private static final Recorded recorded = new Recorded();
    private static volatile Canned canned;
    private static final ObjectMapper mapper = new ObjectMapper();

    private static final String QUEUE_JSON = "{"
            + "\"name\":\"emails\",\"state\":\"running\","
            + "\"rate_limits\":{\"max_dispatches_per_second\":50.0,\"max_burst_size\":10,\"max_concurrent_dispatches\":5},"
            + "\"retry\":{\"max_attempts\":5,\"max_retry_duration_seconds\":0,\"min_backoff_seconds\":0.5,"
            + "\"max_backoff_seconds\":3600,\"max_doublings\":16},"
            + "\"target\":{\"base_url\":\"https://api.example.com\",\"headers\":{\"X-Auth\":\"t\"},\"has_signing_secret\":true},"
            + "\"dead_letter_queue\":\"dead\","
            + "\"created_at\":\"2026-08-02T10:00:00Z\",\"updated_at\":\"2026-08-02T11:30:00Z\"}";

    private static final String TASK_JSON = "{"
            + "\"id\":\"t-1\",\"queue\":\"q1\",\"state\":\"pending\","
            + "\"url\":\"https://api.example.com/hooks/x\",\"method\":\"POST\","
            + "\"schedule_time\":\"2026-08-02T12:00:01.500Z\",\"created_at\":\"2026-08-02T12:00:00Z\","
            + "\"dispatch_deadline_seconds\":600,\"dispatch_count\":0,\"response_count\":0}";

    @BeforeAll
    static void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", PushqClientTest::handle);
        server.start();
        client = Pushq.builder()
                .baseUrl("http://127.0.0.1:" + server.getAddress().getPort())
                .apiKey("test-key")
                .timeout(Duration.ofSeconds(5))
                // Retries off: these tests assert exact request bodies, and a
                // retrying client adds a generated task_id. See RetryTest.
                .noRetry()
                .build();
    }

    @AfterAll
    static void stopServer() {
        server.stop(0);
    }

    @BeforeEach
    void reset() {
        canned = new Canned(200, "application/json", "{}");
        recorded.method = null;
        recorded.uri = null;
        recorded.authorization = null;
        recorded.contentType = null;
        recorded.body = new byte[0];
    }

    private static void handle(HttpExchange exchange) throws IOException {
        recorded.method = exchange.getRequestMethod();
        recorded.uri = exchange.getRequestURI();
        recorded.authorization = exchange.getRequestHeaders().getFirst("Authorization");
        recorded.contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        recorded.body = exchange.getRequestBody().readAllBytes();

        Canned c = canned;
        byte[] respBody = c.body == null ? new byte[0] : c.body.getBytes(StandardCharsets.UTF_8);
        if (c.contentType != null) {
            exchange.getResponseHeaders().set("Content-Type", c.contentType);
        }
        if (respBody.length == 0) {
            exchange.sendResponseHeaders(c.status, -1);
        } else {
            exchange.sendResponseHeaders(c.status, respBody.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(respBody);
            }
        }
        exchange.close();
    }

    private JsonNode requestJson() throws IOException {
        return mapper.readTree(recorded.body);
    }

    // ---------------------------------------------------------------- queues

    @Test
    void upsertQueueSerializesConfigAndParsesResponse() throws IOException {
        canned = new Canned(201, "application/json", QUEUE_JSON);

        QueueConfig cfg = QueueConfig.builder()
                .rateLimits(RateLimits.builder()
                        .maxDispatchesPerSecond(50.0)
                        .maxBurstSize(10)
                        .maxConcurrentDispatches(5)
                        .build())
                .retry(RetryConfig.builder().maxAttempts(5).minBackoffSeconds(0.5).build())
                .target(Target.builder()
                        .baseUrl("https://api.example.com")
                        .header("X-Auth", "t")
                        .signingSecret("whsec_c2VjcmV0")
                        .build())
                .deadLetterQueue("dead")
                .build();

        Queue q = client.upsertQueue("emails", cfg);

        // Request line + headers.
        assertEquals("PUT", recorded.method);
        assertEquals("/v1/queues/emails", recorded.uri.getRawPath());
        assertEquals("Bearer test-key", recorded.authorization);
        assertEquals("application/json", recorded.contentType);

        // Body: snake_case field names, only the fields that were set.
        JsonNode body = requestJson();
        assertEquals(50.0, body.at("/rate_limits/max_dispatches_per_second").asDouble());
        assertEquals(10, body.at("/rate_limits/max_burst_size").asInt());
        assertEquals(5, body.at("/rate_limits/max_concurrent_dispatches").asInt());
        assertEquals(5, body.at("/retry/max_attempts").asInt());
        assertEquals(0.5, body.at("/retry/min_backoff_seconds").asDouble());
        assertFalse(body.get("retry").has("max_retry_duration_seconds"),
                "unset retry fields must not serialize");
        assertFalse(body.get("retry").has("max_backoff_seconds"));
        assertEquals("https://api.example.com", body.at("/target/base_url").asText());
        assertEquals("t", body.at("/target/headers/X-Auth").asText());
        assertEquals("whsec_c2VjcmV0", body.at("/target/signing_secret").asText());
        assertEquals("dead", body.get("dead_letter_queue").asText());
        assertFalse(body.has("name"), "upsert body must not carry the name (it is in the path)");
        assertFalse(body.has("state"), "upsert must never send a run state");

        // Response parsing.
        assertEquals("emails", q.getName());
        assertEquals("running", q.getState());
        assertEquals(10, q.getRateLimits().getMaxBurstSize());
        assertEquals(50.0, q.getRateLimits().getMaxDispatchesPerSecond());
        assertEquals(5, q.getRetry().getMaxAttempts());
        assertEquals("https://api.example.com", q.getTarget().getBaseUrl());
        assertEquals(Boolean.TRUE, q.getTarget().getHasSigningSecret());
        assertNull(q.getTarget().getSigningSecret(), "secret is never returned");
        assertEquals("dead", q.getDeadLetterQueue());
        assertEquals(Instant.parse("2026-08-02T10:00:00Z"), q.getCreatedAt());
        assertEquals(Instant.parse("2026-08-02T11:30:00Z"), q.getUpdatedAt());
    }

    @Test
    void createQueuePostsNamePlusConfig() throws IOException {
        canned = new Canned(201, "application/json", QUEUE_JSON);

        client.createQueue("emails", QueueConfig.builder()
                .rateLimits(RateLimits.builder().maxDispatchesPerSecond(2.0).build())
                .build());

        assertEquals("POST", recorded.method);
        assertEquals("/v1/queues", recorded.uri.getRawPath());
        JsonNode body = requestJson();
        assertEquals("emails", body.get("name").asText());
        assertEquals(2.0, body.at("/rate_limits/max_dispatches_per_second").asDouble());
    }

    @Test
    void createQueueSendsHourlyRateLimit() throws IOException {
        canned = new Canned(201, "application/json", QUEUE_JSON);

        client.createQueue("emails", QueueConfig.builder()
                .rateLimits(RateLimits.builder().maxDispatchesPerHour(1000).build())
                .build());

        JsonNode rl = requestJson().get("rate_limits");
        assertEquals(1000, rl.get("max_dispatches_per_hour").asInt());
        assertFalse(rl.has("max_dispatches_per_second"));
    }

    @Test
    void patchQueueSendsOnlySetFields() throws IOException {
        canned = new Canned(200, "application/json", QUEUE_JSON);

        client.patchQueue("emails", QueuePatch.builder().state("paused").build());

        assertEquals("PATCH", recorded.method);
        assertEquals("/v1/queues/emails", recorded.uri.getRawPath());
        JsonNode body = requestJson();
        assertEquals("paused", body.get("state").asText());
        assertFalse(body.has("rate_limits"));
        assertFalse(body.has("retry"));
    }

    @Test
    void listQueuesAndStatsEncodeQueryParams() {
        canned = new Canned(200, "application/json",
                "{\"queues\":[" + QUEUE_JSON + "],\"next_page_token\":\"tok2\"}");
        QueuePage page = client.listQueues(ListQueuesParams.builder()
                .namePrefix("em")
                .pageSize(50)
                .pageToken("tok1")
                .build());
        assertEquals("/v1/queues", recorded.uri.getRawPath());
        assertEquals("name_prefix=em&page_size=50&page_token=tok1", recorded.uri.getRawQuery());
        assertEquals(1, page.getQueues().size());
        assertEquals("emails", page.getQueues().get(0).getName());
        assertEquals("tok2", page.getNextPageToken());

        canned = new Canned(200, "application/json",
                "{\"state\":\"running\",\"pending\":3,\"scheduled_future\":7,"
                        + "\"dispatched_last_1m\":12,\"errors_last_1m\":1,"
                        + "\"oldest_due_at\":\"2026-08-02T09:00:00Z\",\"oldest_due_age_seconds\":4.5}");
        QueueStats stats = client.queueStats("emails", "ab c");
        assertEquals("/v1/queues/emails/stats", recorded.uri.getRawPath());
        assertEquals("id_prefix=ab%20c", recorded.uri.getRawQuery(), "query values must be percent-encoded");
        assertEquals(3L, stats.getPending());
        assertEquals(7L, stats.getScheduledFuture());
        assertEquals(12L, stats.getDispatchedLast1m());
        assertEquals(Instant.parse("2026-08-02T09:00:00Z"), stats.getOldestDueAt());
        assertEquals(4.5, stats.getOldestDueAgeSeconds());
    }

    @Test
    void deleteQueueAccepts204NoBody() {
        canned = new Canned(204, null, null);
        assertDoesNotThrow(() -> client.deleteQueue("emails"));
        assertEquals("DELETE", recorded.method);
        assertEquals("/v1/queues/emails", recorded.uri.getRawPath());
    }

    // -------------------------------------------------------- colon endpoints

    @Test
    void pauseResumePurgeHitRawColonPaths() {
        canned = new Canned(200, "application/json", QUEUE_JSON);
        Queue q = client.pauseQueue("q1");
        assertEquals("POST", recorded.method);
        assertEquals("/v1/queues/q1:pause", recorded.uri.getRawPath(),
                "colon must not be percent-encoded");
        assertFalse(recorded.uri.toString().contains("%3A"));
        assertEquals("emails", q.getName());

        client.resumeQueue("q1");
        assertEquals("/v1/queues/q1:resume", recorded.uri.getRawPath());

        canned = new Canned(202, "application/json", QUEUE_JSON); // purge returns 202
        assertDoesNotThrow(() -> client.purgeQueue("q1"));
        assertEquals("/v1/queues/q1:purge", recorded.uri.getRawPath());
    }

    @Test
    void batchAndRunHitRawColonPaths() {
        canned = new Canned(200, "application/json",
                "{\"results\":[{\"index\":0,\"task\":" + TASK_JSON + "},"
                        + "{\"index\":1,\"error\":{\"code\":\"already_exists\",\"detail\":\"duplicate id\"}}]}");
        List<BatchResult> results = client.createTasks("q1", Arrays.asList(
                TaskCreate.builder().url("https://a.example/1").build(),
                TaskCreate.builder().url("https://a.example/2").taskId("dup").build()));

        assertEquals("POST", recorded.method);
        assertEquals("/v1/queues/q1/tasks:batch", recorded.uri.getRawPath());
        assertFalse(recorded.uri.toString().contains("%3A"));
        assertEquals(2, results.size());
        assertTrue(results.get(0).isSuccess());
        assertEquals("t-1", results.get(0).getTask().getId());
        assertFalse(results.get(1).isSuccess());
        assertEquals("already_exists", results.get(1).getError().getCode());
        assertEquals("duplicate id", results.get(1).getError().getDetail());

        canned = new Canned(200, "application/json", TASK_JSON);
        Task run = client.runTask("q1", "t-1");
        assertEquals("POST", recorded.method);
        assertEquals("/v1/queues/q1/tasks/t-1:run", recorded.uri.getRawPath());
        assertFalse(recorded.uri.toString().contains("%3A"));
        assertEquals("t-1", run.getId());
    }

    @Test
    void batchRequestBodyWrapsTasksArray() throws IOException {
        canned = new Canned(200, "application/json", "{\"results\":[]}");
        client.createTasks("q1", List.of(TaskCreate.builder().path("/a").build()));
        JsonNode body = requestJson();
        assertTrue(body.get("tasks").isArray());
        assertEquals(1, body.get("tasks").size());
        assertEquals("/a", body.at("/tasks/0/path").asText());
    }

    // ------------------------------------------------------------------ tasks

    enum Plan { PRO }

    /** A typed body, as an application would model it. */
    static final class SendDm {
        @com.fasterxml.jackson.annotation.JsonProperty("account_id")
        public final long accountId;
        public final String text;
        public final Instant at;
        public final Plan plan;
        public final String note = null;

        SendDm(long accountId, String text, Instant at, Plan plan) {
            this.accountId = accountId;
            this.text = text;
            this.at = at;
            this.plan = plan;
        }
    }

    @Test
    void createTaskWithTypedJsonBodyKeepsTheModelsJson() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);

        SendDm dm = new SendDm(42, "hi", Instant.parse("2026-01-02T03:04:05Z"), Plan.PRO);
        TaskCreate task = TaskCreate.builder().path("/hooks/dm").jsonBody(dm).build();
        assertTrue(task.getJsonBody() == dm, "getJsonBody returns the object as given");
        client.createTask("q1", task);

        assertEquals(
                mapper.readTree("{\"account_id\":42,\"text\":\"hi\",\"at\":\"2026-01-02T03:04:05Z\","
                        + "\"plan\":\"PRO\",\"note\":null}"),
                requestJson().get("json_body"));
    }

    @Test
    void createTaskWithJsonBodyUsesTheCallersMapper() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);

        ObjectMapper camel = new ObjectMapper()
                .setPropertyNamingStrategy(com.fasterxml.jackson.databind.PropertyNamingStrategies.UPPER_CAMEL_CASE)
                .setSerializationInclusion(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        SendDm dm = new SendDm(42, "hi", Instant.parse("2026-01-02T03:04:05Z"), Plan.PRO);
        client.createTask("q1", TaskCreate.builder().path("/hooks/dm").jsonBody(dm, camel).build());

        assertEquals(
                mapper.readTree("{\"account_id\":42,\"Text\":\"hi\",\"At\":\"2026-01-02T03:04:05Z\",\"Plan\":\"PRO\"}"),
                requestJson().get("json_body"));
    }

    @Test
    void createQueueIsSentOnTasksAndBatches() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);
        QueueConfig cfg = QueueConfig.builder()
                .rateLimits(RateLimits.builder().maxDispatchesPerSecond(10).build())
                .build();
        client.createTask("q1", TaskCreate.builder().path("/p").createQueue(cfg).build());
        assertEquals(mapper.readTree("{\"rate_limits\":{\"max_dispatches_per_second\":10.0}}"),
                requestJson().get("create_queue"));

        client.createTask("q1", TaskCreate.builder().path("/p").createQueue(new QueueConfig()).build());
        assertEquals(mapper.readTree("{}"), requestJson().get("create_queue"));

        canned = new Canned(200, "application/json", "{\"results\":[]}");
        client.createTasks("q1", List.of(TaskCreate.builder().path("/p").build()), cfg);
        JsonNode batch = requestJson();
        assertEquals(10.0, batch.at("/create_queue/rate_limits/max_dispatches_per_second").asDouble());
        assertFalse(batch.at("/tasks/0").has("create_queue"));

        assertThrows(IllegalArgumentException.class, () -> client.createTasks("q1",
                List.of(TaskCreate.builder().path("/p").createQueue(cfg).build())));
    }

    @Test
    void createTaskWithJsonBodySendsJsonBodyField() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("a", 1);
        payload.put("b", "two");
        Task t = client.createTask("q1", TaskCreate.builder()
                .taskId("t-1")
                .path("/hooks/x")
                .header("X-Trace", "abc")
                .jsonBody(payload)
                .delaySeconds(1.5)
                .build());

        assertEquals("POST", recorded.method);
        assertEquals("/v1/queues/q1/tasks", recorded.uri.getRawPath());

        JsonNode body = requestJson();
        assertTrue(body.get("json_body").isObject(), "json_body must be an embedded JSON object");
        assertEquals(mapper.readTree("{\"a\":1,\"b\":\"two\"}"), body.get("json_body"));
        assertEquals("t-1", body.get("task_id").asText());
        assertEquals("/hooks/x", body.get("path").asText());
        assertEquals("abc", body.at("/headers/X-Trace").asText());
        assertEquals(1.5, body.get("delay_seconds").asDouble());
        assertFalse(body.has("body_base64"), "jsonBody and body_base64 are exclusive");
        assertFalse(body.has("url"));
        assertFalse(body.has("schedule_time"));

        // Response parsing.
        assertEquals("t-1", t.getId());
        assertEquals("pending", t.getState());
        assertEquals(Instant.parse("2026-08-02T12:00:01.500Z"), t.getScheduleTime());
        assertEquals(600.0, t.getDispatchDeadlineSeconds());
    }

    @Test
    void createTaskWithRawBodyAndScheduleTime() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);

        client.createTask("q1", TaskCreate.builder()
                .url("https://api.example.com/x")
                .method("PUT")
                .body("hello".getBytes(StandardCharsets.UTF_8))
                .scheduleTime(Instant.parse("2030-01-01T00:00:00Z"))
                .dispatchDeadlineSeconds(120)
                .retry(RetryConfig.builder().maxAttempts(3).build())
                .build());

        JsonNode body = requestJson();
        assertEquals("aGVsbG8=", body.get("body_base64").asText());
        assertEquals("2030-01-01T00:00:00Z", body.get("schedule_time").asText(),
                "Instant must serialize as an RFC 3339 string");
        assertEquals("PUT", body.get("method").asText());
        assertEquals(120.0, body.get("dispatch_deadline_seconds").asDouble());
        assertEquals(3, body.at("/retry/max_attempts").asInt());
        assertFalse(body.has("json_body"));
        assertFalse(body.has("delay_seconds"));
        // The client has retries disabled, so no task_id is generated.
        assertFalse(body.has("task_id"));
    }

    @Test
    void taskCreateBuilderRejectsExclusivePairs() {
        assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .url("https://a.example").path("/p").build());
        assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .body(new byte[]{1}).jsonBody(Map.of("a", 1)).build());
        assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .scheduleTime(Instant.now()).delaySeconds(5).build());
    }

    @Test
    void getTaskViewsListTasksAndAttempts() {
        canned = new Canned(200, "application/json", TASK_JSON);
        client.getTask("q1", "t-1");
        assertEquals("/v1/queues/q1/tasks/t-1", recorded.uri.getRawPath());
        assertNull(recorded.uri.getRawQuery());

        client.getTaskFull("q1", "t-1");
        assertEquals("view=full", recorded.uri.getRawQuery());

        canned = new Canned(200, "application/json",
                "{\"tasks\":[" + TASK_JSON + "],\"next_page_token\":\"\"}");
        TaskPage page = client.listTasks("q1", ListTasksParams.builder()
                .state("pending").idPrefix("t-").view("full").pageSize(10).pageToken("tk").build());
        assertEquals("/v1/queues/q1/tasks", recorded.uri.getRawPath());
        assertEquals("state=pending&id_prefix=t-&view=full&page_size=10&page_token=tk",
                recorded.uri.getRawQuery());
        assertEquals(1, page.getTasks().size());

        canned = new Canned(200, "application/json",
                "{\"attempts\":[{\"number\":2,\"dispatch_time\":\"2026-08-02T12:00:05Z\","
                        + "\"response_status\":503,\"error_kind\":\"non_2xx\","
                        + "\"error_snippet\":\"upstream busy\",\"duration_ms\":41}]}");
        List<Attempt> attempts = client.listAttempts("q1", "t-1");
        assertEquals("/v1/queues/q1/tasks/t-1/attempts", recorded.uri.getRawPath());
        assertEquals(1, attempts.size());
        assertEquals(2, attempts.get(0).getNumber());
        assertEquals(503, attempts.get(0).getResponseStatus());
        assertEquals("non_2xx", attempts.get(0).getErrorKind());
        assertEquals(41L, attempts.get(0).getDurationMs());

        canned = new Canned(204, null, null);
        assertDoesNotThrow(() -> client.deleteTask("q1", "t-1"));
        assertEquals("DELETE", recorded.method);
    }

    // ------------------------------------------- throttling, cooldowns, expiry

    private static final String THROTTLED_QUEUE_JSON = "{"
            + "\"name\":\"ig\",\"state\":\"running\","
            + "\"rate_limits\":{\"max_dispatches_per_second\":0.1388888888888889,\"max_dispatches_per_hour\":500,"
            + "\"max_burst_size\":1,\"max_concurrent_dispatches\":1000,"
            + "\"min_dispatches_per_second\":0.013888888888888888,\"min_dispatches_per_hour\":50,"
            + "\"override_duration_seconds\":21600},"
            + "\"retry\":{\"max_attempts\":100,\"max_retry_duration_seconds\":0,\"min_backoff_seconds\":0.1,"
            + "\"max_backoff_seconds\":3600,\"max_doublings\":16,\"max_cooldown_seconds\":3600,"
            + "\"retry_after_counts_as_attempt\":false,\"max_retry_after_retries\":100},"
            + "\"target\":{\"has_signing_secret\":false},"
            + "\"rate_limit_override\":{\"max_dispatches_per_second\":0.06944444444444445,"
            + "\"max_dispatches_per_hour\":250,\"max_burst_size\":1,"
            + "\"expires_at\":\"2026-08-02T18:00:00Z\",\"source\":\"api\"},"
            + "\"effective_rate_limits\":{\"max_dispatches_per_second\":0.06944444444444445,"
            + "\"max_dispatches_per_hour\":250,\"max_burst_size\":1,\"max_concurrent_dispatches\":1000},"
            + "\"cooldown_until\":\"2026-08-02T12:05:00Z\","
            + "\"last_cooldown\":{\"status\":429,\"task_id\":\"t-9\","
            + "\"started_at\":\"2026-08-02T12:00:00Z\",\"until\":\"2026-08-02T12:05:00Z\"},"
            + "\"created_at\":\"2026-08-02T10:00:00Z\",\"updated_at\":\"2026-08-02T11:30:00Z\"}";

    @Test
    void queueConfigSendsRateFloorsAndRetryAfterSettings() throws IOException {
        canned = new Canned(201, "application/json", THROTTLED_QUEUE_JSON);

        client.upsertQueue("ig", QueueConfig.builder()
                .rateLimits(RateLimits.builder()
                        .maxDispatchesPerHour(500)
                        .minDispatchesPerHour(50)
                        .overrideDurationSeconds(3600)
                        .build())
                .retry(RetryConfig.builder()
                        .maxCooldownSeconds(3600)
                        .retryAfterCountsAsAttempt(false)
                        .maxRetryAfterRetries(100)
                        .build())
                .build());

        JsonNode body = requestJson();
        assertEquals(mapper.readTree("{\"max_dispatches_per_hour\":500,\"min_dispatches_per_hour\":50,"
                + "\"override_duration_seconds\":3600.0}"), body.get("rate_limits"));
        assertEquals(mapper.readTree("{\"max_cooldown_seconds\":3600.0,"
                + "\"retry_after_counts_as_attempt\":false,\"max_retry_after_retries\":100}"), body.get("retry"));
        assertTrue(body.at("/retry/retry_after_counts_as_attempt").isBoolean(),
                "false must be sent, not dropped");

        client.createQueue("ig", QueueConfig.builder()
                .rateLimits(RateLimits.builder().maxDispatchesPerSecond(5).minDispatchesPerSecond(0.5).build())
                .build());
        assertEquals(0.5, requestJson().at("/rate_limits/min_dispatches_per_second").asDouble());
        assertFalse(requestJson().get("rate_limits").has("min_dispatches_per_hour"));
    }

    @Test
    void patchQueueSetsClearsOrLeavesRateLimitOverride() throws IOException {
        canned = new Canned(200, "application/json", THROTTLED_QUEUE_JSON);

        // Set.
        client.patchQueue("ig", QueuePatch.builder()
                .rateLimitOverride(RateLimitOverride.builder()
                        .maxDispatchesPerHour(250)
                        .expiresInSeconds(21600)
                        .build())
                .build());
        assertEquals("PATCH", recorded.method);
        assertEquals(mapper.readTree("{\"rate_limit_override\":"
                + "{\"max_dispatches_per_hour\":250,\"expires_in_seconds\":21600.0}}"), requestJson());

        client.patchQueue("ig", QueuePatch.builder()
                .rateLimitOverride(RateLimitOverride.builder()
                        .maxDispatchesPerSecond(2)
                        .maxBurstSize(4)
                        .expiresAt(Instant.parse("2026-08-03T00:00:00Z"))
                        .build())
                .build());
        assertEquals(mapper.readTree("{\"rate_limit_override\":{\"max_dispatches_per_second\":2.0,"
                + "\"max_burst_size\":4,\"expires_at\":\"2026-08-03T00:00:00Z\"}}"), requestJson());

        // Clear: an explicit JSON null.
        client.patchQueue("ig", QueuePatch.builder().state("running").clearRateLimitOverride().build());
        JsonNode cleared = requestJson();
        assertTrue(cleared.has("rate_limit_override"), "clear must send the key");
        assertTrue(cleared.get("rate_limit_override").isNull(), "clear must send JSON null");
        assertEquals("running", cleared.get("state").asText());
        assertFalse(cleared.has("clearRateLimitOverride"));
        assertFalse(cleared.has("clear_rate_limit_override"));

        // The later call wins on the builder.
        client.patchQueue("ig", QueuePatch.builder()
                .clearRateLimitOverride()
                .rateLimitOverride(RateLimitOverride.builder().maxDispatchesPerHour(10).expiresInSeconds(60).build())
                .build());
        assertEquals(10, requestJson().at("/rate_limit_override/max_dispatches_per_hour").asInt());

        // Unset: omitted, so the server leaves the override unchanged.
        client.patchQueue("ig", QueuePatch.builder()
                .rateLimits(RateLimits.builder().maxDispatchesPerHour(600).build())
                .build());
        JsonNode unset = requestJson();
        assertFalse(unset.has("rate_limit_override"), "an unset override must not be sent");
        assertEquals(mapper.readTree("{\"rate_limits\":{\"max_dispatches_per_hour\":600}}"), unset);

        client.patchQueue("ig", QueuePatch.builder().rateLimitOverride(null).build());
        assertEquals(mapper.readTree("{}"), requestJson());

        client.patchQueue("ig", null);
        assertEquals(mapper.readTree("{}"), requestJson());
    }

    @Test
    void queueResponseParsesOverrideEffectiveRatesAndCooldown() {
        canned = new Canned(200, "application/json", THROTTLED_QUEUE_JSON);
        Queue q = client.getQueue("ig");

        assertEquals(500, q.getRateLimits().getMaxDispatchesPerHour());
        assertEquals(50, q.getRateLimits().getMinDispatchesPerHour());
        assertEquals(0.013888888888888888, q.getRateLimits().getMinDispatchesPerSecond());
        assertEquals(21600.0, q.getRateLimits().getOverrideDurationSeconds());

        assertEquals(3600.0, q.getRetry().getMaxCooldownSeconds());
        assertEquals(Boolean.FALSE, q.getRetry().getRetryAfterCountsAsAttempt());
        assertEquals(100, q.getRetry().getMaxRetryAfterRetries());

        RateLimitOverride o = q.getRateLimitOverride();
        assertEquals(250, o.getMaxDispatchesPerHour());
        assertEquals(1, o.getMaxBurstSize());
        assertEquals(Instant.parse("2026-08-02T18:00:00Z"), o.getExpiresAt());
        assertEquals("api", o.getSource());
        assertNull(o.getExpiresInSeconds());

        assertEquals(250, q.getEffectiveRateLimits().getMaxDispatchesPerHour());
        assertEquals(1000, q.getEffectiveRateLimits().getMaxConcurrentDispatches());

        assertEquals(Instant.parse("2026-08-02T12:05:00Z"), q.getCooldownUntil());
        assertEquals(429, q.getLastCooldown().getStatus());
        assertEquals("t-9", q.getLastCooldown().getTaskId());
        assertEquals(Instant.parse("2026-08-02T12:00:00Z"), q.getLastCooldown().getStartedAt());
        assertEquals(Instant.parse("2026-08-02T12:05:00Z"), q.getLastCooldown().getUntil());

        // A plain queue: no override, no cooldown.
        canned = new Canned(200, "application/json",
                QUEUE_JSON.replace("\"dead_letter_queue\"",
                        "\"rate_limit_override\":null,\"cooldown_until\":null,\"dead_letter_queue\""));
        Queue plain = client.getQueue("emails");
        assertNull(plain.getRateLimitOverride());
        assertNull(plain.getCooldownUntil());
        assertNull(plain.getLastCooldown());
    }

    @Test
    void createTaskSendsExpiryOnSingleAndBatch() throws IOException {
        canned = new Canned(201, "application/json", TASK_JSON);

        client.createTask("q1", TaskCreate.builder().path("/p").expireAfterSeconds(604800).build());
        JsonNode body = requestJson();
        assertEquals(604800.0, body.get("expire_after_seconds").asDouble());
        assertFalse(body.has("expires_at"));

        client.createTask("q1", TaskCreate.builder()
                .path("/p").expiresAt(Instant.parse("2030-01-01T00:00:00Z")).build());
        body = requestJson();
        assertEquals("2030-01-01T00:00:00Z", body.get("expires_at").asText());
        assertFalse(body.has("expire_after_seconds"));

        client.createTask("q1", TaskCreate.builder().path("/p").build());
        assertFalse(requestJson().has("expires_at"));
        assertFalse(requestJson().has("expire_after_seconds"));

        canned = new Canned(200, "application/json", "{\"results\":[]}");
        client.createTasks("q1", List.of(
                TaskCreate.builder().path("/a").expireAfterSeconds(60).build(),
                TaskCreate.builder().path("/b").expiresAt(Instant.parse("2030-01-01T00:00:00Z")).build()));
        JsonNode batch = requestJson();
        assertEquals(60.0, batch.at("/tasks/0/expire_after_seconds").asDouble());
        assertEquals("2030-01-01T00:00:00Z", batch.at("/tasks/1/expires_at").asText());

        assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .path("/p").expiresAt(Instant.now()).expireAfterSeconds(60).build());
    }

    @Test
    void expiredTaskAndStatsParse() {
        canned = new Canned(200, "application/json", "{"
                + "\"id\":\"t-2\",\"queue\":\"q1\",\"state\":\"expired\","
                + "\"url\":\"https://api.example.com/x\",\"method\":\"POST\","
                + "\"dispatch_deadline_seconds\":600,\"dispatch_count\":0,\"response_count\":0,"
                + "\"expires_at\":\"2026-08-09T12:00:00Z\",\"retry_after_retries\":3}");
        Task t = client.getTask("q1", "t-2");
        assertEquals("expired", t.getState());
        assertEquals(Instant.parse("2026-08-09T12:00:00Z"), t.getExpiresAt());
        assertEquals(3, t.getRetryAfterRetries());

        canned = new Canned(200, "application/json", TASK_JSON);
        Task plain = client.getTask("q1", "t-1");
        assertNull(plain.getExpiresAt());

        canned = new Canned(200, "application/json", "{\"tasks\":[],\"next_page_token\":\"\"}");
        client.listTasks("q1", ListTasksParams.builder().state("expired").build());
        assertEquals("state=expired", recorded.uri.getRawQuery());

        canned = new Canned(200, "application/json",
                "{\"state\":\"running\",\"pending\":0,\"expired\":4,\"expired_last_1m\":1,\"expired_last_1h\":2}");
        QueueStats stats = client.queueStats("q1");
        assertEquals(4L, stats.getExpired());
        assertEquals(1L, stats.getExpiredLast1m());
        assertEquals(2L, stats.getExpiredLast1h());
    }

    // ----------------------------------------------------------------- errors

    @Test
    void problemJsonBecomesPushqException() {
        canned = new Canned(409, "application/problem+json",
                "{\"type\":\"about:blank\",\"title\":\"Conflict\",\"status\":409,"
                        + "\"code\":\"already_exists\",\"detail\":\"task 't-1' already exists\"}");

        PushqException e = assertThrows(PushqException.class,
                () -> client.createTask("q1", TaskCreate.builder().taskId("t-1").path("/x").build()));

        assertEquals(409, e.getStatus());
        assertEquals("already_exists", e.getCode());
        assertEquals("task 't-1' already exists", e.getDetail());
        assertTrue(e.getMessage().contains("already_exists"));
        assertTrue(e.getMessage().contains("409"));
    }

    @Test
    void notFoundProblemOnGetQueue() {
        canned = new Canned(404, "application/problem+json",
                "{\"status\":404,\"code\":\"not_found\",\"detail\":\"queue 'nope' not found\"}");
        PushqException e = assertThrows(PushqException.class, () -> client.getQueue("nope"));
        assertEquals(404, e.getStatus());
        assertEquals("not_found", e.getCode());
    }

    @Test
    void nonJsonErrorBodyIsTolerated() {
        canned = new Canned(500, "text/plain", "boom: something broke");
        PushqException e = assertThrows(PushqException.class, () -> client.getQueue("q1"));
        assertEquals(500, e.getStatus());
        assertEquals("internal", e.getCode(), "non-problem+json errors get code internal");
        assertTrue(e.isCode("internal"));
        assertEquals("boom: something broke", e.getDetail());

        canned = new Canned(502, "text/html", "");
        e = assertThrows(PushqException.class, () -> client.getQueue("q1"));
        assertEquals("internal", e.getCode());
    }

    @Test
    void isCodeMatchesTheMachineCode() {
        PushqException e = new PushqException(404, "not_found", "gone");
        assertTrue(e.isCode("not_found"));
        assertFalse(e.isCode("already_exists"));
        assertFalse(e.isCode(null));
        PushqException transport = new PushqException("down", new IOException("x"));
        assertFalse(transport.isCode("internal"));
        assertNull(transport.getCode());
    }

    // ----------------------------------------------------------- parity items

    @Test
    void listQueuesSendsStateAndTaskCountsAndDecodesTaskCount() {
        canned = new Canned(200, "application/json",
                "{\"queues\":[" + QUEUE_JSON.replace("\"dead_letter_queue\"", "\"task_count\":42,\"dead_letter_queue\"")
                        + "]}");
        QueuePage page = client.listQueues(ListQueuesParams.builder()
                .state("paused").taskCounts(true).build());
        assertEquals("state=paused&task_counts=true", recorded.uri.getRawQuery());
        assertEquals(42L, page.getQueues().get(0).getTaskCount());

        canned = new Canned(200, "application/json", "{\"queues\":[" + QUEUE_JSON + "]}");
        page = client.listQueues(ListQueuesParams.builder().taskCounts(false).build());
        assertNull(recorded.uri.getRawQuery(), "task_counts=false is not sent");
        assertNull(page.getQueues().get(0).getTaskCount(), "absent unless requested");
    }

    @Test
    void countQueuesHitsColonPath() {
        canned = new Canned(200, "application/json",
                "{\"total\":6,\"running\":3,\"paused\":2,\"disabled\":1}");
        QueueCounts c = client.countQueues();
        assertEquals("GET", recorded.method);
        assertEquals("/v1/queues:count", recorded.uri.getRawPath());
        assertNull(recorded.uri.getRawQuery());
        assertEquals(6, c.getTotal());
        assertEquals(3, c.getRunning());
        assertEquals(2, c.getPaused());
        assertEquals(1, c.getDisabled());

        client.countQueues("em");
        assertEquals("name_prefix=em", recorded.uri.getRawQuery());
    }

    @Test
    void taskBodyDecodesBase64() {
        canned = new Canned(200, "application/json",
                TASK_JSON.replace("\"method\":\"POST\"", "\"method\":\"POST\",\"body_base64\":\"aGVsbG8=\""));
        Task full = client.getTaskFull("q1", "t-1");
        assertEquals("hello", new String(full.body(), StandardCharsets.UTF_8));

        canned = new Canned(200, "application/json", TASK_JSON);
        assertNull(client.getTask("q1", "t-1").body());
    }

    @Test
    void taskCreateRejectsAllExclusivePairs() {
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .path("/p").expiresAt(Instant.now()).expireAfterSeconds(60).build());
        assertTrue(e.getMessage().contains("expiresAt"));
        assertTrue(assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .url("https://a.example").path("/p").build()).getMessage().contains("url"));
        assertTrue(assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .body(new byte[]{1}).jsonBody(Map.of("a", 1)).build()).getMessage().contains("jsonBody"));
        assertTrue(assertThrows(IllegalStateException.class, () -> TaskCreate.builder()
                .scheduleTime(Instant.now()).delaySeconds(5).build()).getMessage().contains("delaySeconds"));
    }
}
