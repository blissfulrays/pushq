package io.pushq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** enqueue and the flusher against a scripted stub server. */
class FallbackTest {

    private static final Pattern UUID7 =
            Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$");

    /** Tiny retry budget so deferrals happen fast. */
    private static final RetryPolicy TINY = RetryPolicy.builder()
            .initialDelay(Duration.ofMillis(1))
            .maxDelay(Duration.ofMillis(2))
            .maxElapsed(Duration.ofMillis(30))
            .build();

    static final class Req {
        final String method;
        final String path;
        final byte[] body;

        Req(String method, String path, byte[] body) {
            this.method = method;
            this.path = path;
            this.body = body;
        }

        JsonNode json() throws IOException {
            return Json.MAPPER.readTree(body);
        }
    }

    static final class Resp {
        final int status;
        final String body;
        final long sleepMs;

        Resp(int status, String body, long sleepMs) {
            this.status = status;
            this.body = body;
            this.sleepMs = sleepMs;
        }
    }

    static Resp resp(int status, String body) {
        return new Resp(status, body, 0);
    }

    static String problem(int status, String code) {
        return "{\"status\":" + status + ",\"code\":\"" + code + "\",\"detail\":\"" + code + "\"}";
    }

    static String taskJson(String id) {
        return "{\"id\":\"" + id + "\",\"queue\":\"q1\",\"state\":\"pending\"}";
    }

    @TempDir
    Path tmp;

    private HttpServer server;
    private String baseUrl;
    private final List<Req> requests = new CopyOnWriteArrayList<>();
    private volatile Function<Req, Resp> handler = r -> resp(599, "no handler");
    private final List<Pushq> clients = new ArrayList<>();

    private final List<String> events = new CopyOnWriteArrayList<>();
    private final List<Exception> errors = new CopyOnWriteArrayList<>();
    private final Map<String, Boolean> deliveredAlreadyExisted = new ConcurrentHashMap<>();

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        for (Pushq c : clients) {
            c.close();
        }
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        Req req = new Req(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(),
                exchange.getRequestBody().readAllBytes());
        requests.add(req);
        Resp r = handler.apply(req);
        if (r.sleepMs > 0) {
            try {
                Thread.sleep(r.sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        byte[] body = r.body == null ? new byte[0] : r.body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type",
                r.status / 100 == 2 ? "application/json" : "application/problem+json");
        try {
            if (body.length == 0) {
                exchange.sendResponseHeaders(r.status, -1);
            } else {
                exchange.sendResponseHeaders(r.status, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            }
        } catch (IOException clientGone) {
            // e.g. the client timed out
        }
        exchange.close();
    }

    private Fallback.Builder fallback(FallbackStore store) {
        return Fallback.builder(store)
                .autoFlush(false)
                .onDeferred((info, err) -> events.add("deferred:" + info.getTaskId()))
                .onDelivered((info, task, already) -> {
                    events.add("delivered:" + info.getTaskId());
                    deliveredAlreadyExisted.put(info.getTaskId(), already);
                })
                .onDropped((info, reason, err) -> events.add("dropped:" + info.getTaskId() + ":" + reason))
                .onError(errors::add);
    }

    private Pushq client(Fallback fb) {
        return client(fb, TINY, baseUrl);
    }

    private Pushq client(Fallback fb, RetryPolicy retry, String url) {
        Pushq.Builder b = Pushq.builder().baseUrl(url).apiKey("secret-api-key").timeout(Duration.ofSeconds(5))
                .retry(retry);
        if (fb != null) {
            b.fallback(fb);
        }
        Pushq c = b.build();
        clients.add(c);
        return c;
    }

    private static TaskCreate task() {
        return TaskCreate.builder().path("/hook").jsonBody(Collections.singletonMap("n", 1)).build();
    }

    private static FallbackRecord onlyRecord(MemoryStore store) throws IOException {
        assertEquals(1, store.records.size());
        return FallbackRecord.parse(store.records.values().iterator().next());
    }

    /** Seeds a record as an earlier deferral would have saved it. */
    private static String seed(MemoryStore store, String url, String taskId, Instant savedAt,
                               boolean mayHaveApplied, ObjectNode extra) {
        ObjectNode req = Pushq.taskRequestBody(TaskCreate.builder().taskId(taskId).path("/hook").build(), null);
        if (extra != null) {
            req.setAll(extra);
        }
        FallbackRecord r = FallbackRecord.create(url, "q1", taskId, req, savedAt, mayHaveApplied, 1,
                "503 unavailable");
        String key = FallbackRecord.key(url, "q1", taskId);
        store.records.put(key, r.toBytes());
        return key;
    }

    private String seed(MemoryStore store, String taskId) {
        return seed(store, baseUrl, taskId, Instant.now(), false, null);
    }

    private long posts() {
        return requests.stream().filter(r -> r.method.equals("POST")).count();
    }

    private static void waitUntil(BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not met within " + timeoutMs + "ms");
            }
            Thread.sleep(20);
        }
    }

    // ================================================================== enqueue

    @Test
    void enqueueCreated() throws IOException {
        handler = r -> resp(201, taskJson("srv-id"));
        MemoryStore store = new MemoryStore();
        EnqueueResult r = client(fallback(store).build()).enqueue("q1", task());
        assertEquals(EnqueueResult.Status.CREATED, r.getStatus());
        assertTrue(r.isCreated());
        assertEquals("srv-id", r.getTask().getId());
        assertNull(r.getError());
        assertTrue(UUID7.matcher(requests.get(0).json().get("task_id").asText()).matches());
        assertTrue(store.records.isEmpty());
    }

    @Test
    void enqueueDefersOn503AfterRetries() throws IOException {
        handler = r -> resp(503, problem(503, "unavailable"));
        MemoryStore store = new MemoryStore();
        Pushq c = client(fallback(store).build());
        EnqueueResult r = c.enqueue("q1", TaskCreate.builder().path("/hook")
                .jsonBody(Collections.singletonMap("secret", "body-value")).header("X-H", "v").build());

        assertEquals(EnqueueResult.Status.DEFERRED, r.getStatus());
        assertTrue(UUID7.matcher(r.getTaskId()).matches());
        assertNull(r.getTask());
        assertEquals(503, r.getError().getStatus());
        assertTrue(requests.size() > 1, "the normal retries ran first");
        assertEquals(1, c.pendingCount());

        FallbackRecord rec = onlyRecord(store);
        assertEquals(baseUrl, rec.baseUrl());
        assertEquals("q1", rec.queue());
        assertEquals(r.getTaskId(), rec.taskId());
        assertEquals(requests.get(0).json(), rec.request(), "request is the exact create body");
        assertTrue(rec.mayHaveApplied());
        assertEquals(requests.size(), rec.attempts());
        assertTrue(rec.lastError().startsWith("503 unavailable"), rec.lastError());
        assertEquals(FallbackRecord.key(baseUrl, "q1", r.getTaskId()), store.records.keySet().iterator().next());
        String raw = new String(store.records.values().iterator().next(), StandardCharsets.UTF_8);
        assertFalse(raw.contains("secret-api-key"), "the API key is never stored");
        assertFalse(rec.lastError().contains("body-value"));
        assertEquals(Collections.singletonList("deferred:" + r.getTaskId()), events);
    }

    @Test
    void enqueueDefersOnConnectionRefusedAndTimeout() throws IOException {
        MemoryStore store = new MemoryStore();
        int closed = PushqServer.freePort();
        EnqueueResult refused = client(fallback(store).build(), TINY, "http://127.0.0.1:" + closed)
                .enqueue("q1", task());
        assertTrue(refused.isDeferred());
        assertEquals(0, refused.getError().getStatus());
        FallbackRecord rec = onlyRecord(store);
        assertFalse(rec.mayHaveApplied(), "a refused connection never reached pushq");
        assertTrue(rec.attempts() >= 1);

        MemoryStore store2 = new MemoryStore();
        handler = r -> new Resp(201, taskJson("late"), 1000);
        Pushq slow = Pushq.builder().baseUrl(baseUrl).timeout(Duration.ofMillis(100)).retry(TINY)
                .fallback(fallback(store2).build()).build();
        clients.add(slow);
        EnqueueResult timedOut = slow.enqueue("q1", task());
        assertTrue(timedOut.isDeferred());
        assertTrue(onlyRecord(store2).mayHaveApplied(), "a timed-out request may have been applied");
    }

    @Test
    void enqueueDefersOn429WithoutMayHaveApplied() throws IOException {
        handler = r -> resp(429, problem(429, "resource_exhausted"));
        MemoryStore store = new MemoryStore();
        assertTrue(client(fallback(store).build()).enqueue("q1", task()).isDeferred());
        assertFalse(onlyRecord(store).mayHaveApplied());
    }

    @Test
    void enqueueNeverDefersClientErrors() {
        MemoryStore store = new MemoryStore();
        Pushq c = client(fallback(store).build());
        for (int status : new int[]{400, 401, 403, 404, 409, 413}) {
            String code = status == 409 ? "already_exists" : "invalid_argument";
            handler = r -> resp(status, problem(status, code));
            PushqException e = assertThrows(PushqException.class, () -> c.enqueue("q1", task()));
            assertEquals(status, e.getStatus());
        }
        assertThrows(NullPointerException.class, () -> c.enqueue("q1", null));
        assertThrows(NullPointerException.class, () -> c.enqueue(null, task()));
        assertTrue(store.records.isEmpty());
        assertTrue(events.isEmpty());
    }

    @Test
    void enqueueDoesNotDeferWhenInterrupted() throws Exception {
        handler = r -> resp(503, problem(503, "unavailable"));
        MemoryStore store = new MemoryStore();
        Pushq c = client(fallback(store).build(), RetryPolicy.builder().initialDelay(Duration.ofMillis(200))
                .maxDelay(Duration.ofMillis(200)).maxElapsed(Duration.ofSeconds(30)).build(), baseUrl);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                c.enqueue("q1", task());
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        t.start();
        Thread.sleep(150);
        t.interrupt();
        t.join(5000);
        assertTrue(thrown.get() instanceof PushqException, "got " + thrown.get());
        assertTrue(thrown.get().getCause() instanceof InterruptedException);
        assertTrue(store.records.isEmpty(), "cancellation is never deferred");
    }

    @Test
    void storeFailureThrowsTheOriginalError() throws IOException {
        handler = r -> resp(503, problem(503, "unavailable"));
        MemoryStore store = new MemoryStore();
        store.failPut = new IOException("disk on fire");
        PushqException e = assertThrows(PushqException.class,
                () -> client(fallback(store).build()).enqueue("q1", task()));
        assertEquals(503, e.getStatus());
        assertSame(store.failPut, e.getSuppressed()[0]);
        assertEquals(Collections.singletonList(store.failPut), errors);
        assertTrue(events.isEmpty());

        errors.clear();
        DirectoryStore full = new DirectoryStore(tmp.resolve("full"), 1, 1_000_000);
        Pushq c = client(fallback(full).build());
        assertTrue(c.enqueue("q1", task()).isDeferred());
        PushqException e2 = assertThrows(PushqException.class, () -> c.enqueue("q1", task()));
        assertTrue(e2.getSuppressed()[0] instanceof StoreFullException);
        assertTrue(errors.get(0) instanceof StoreFullException);
        assertEquals(1, c.pendingCount());
    }

    @Test
    void withoutStoreEnqueueBehavesLikeCreateTask() {
        Pushq c = client(null);
        handler = r -> resp(201, taskJson("x"));
        assertTrue(c.enqueue("q1", task()).isCreated());
        handler = r -> resp(503, problem(503, "unavailable"));
        assertEquals(503, assertThrows(PushqException.class, () -> c.enqueue("q1", task())).getStatus());
        assertEquals(0, c.pendingCount());
        FlushReport r = c.flush();
        assertEquals(0, r.getDelivered() + r.getDropped() + r.getRemaining() + r.getErrors());
    }

    @Test
    void taskIdIsGeneratedEvenWithRetriesDisabled() throws IOException {
        handler = r -> resp(503, problem(503, "unavailable"));
        MemoryStore store = new MemoryStore();
        EnqueueResult r = client(fallback(store).build(), RetryPolicy.NONE, baseUrl).enqueue("q1", task());
        assertEquals(1, requests.size());
        assertTrue(UUID7.matcher(requests.get(0).json().get("task_id").asText()).matches());
        assertEquals(requests.get(0).json().get("task_id").asText(), r.getTaskId());
        assertEquals(1, onlyRecord(store).attempts());

        EnqueueResult own = client(fallback(store).build(), RetryPolicy.NONE, baseUrl)
                .enqueue("q1", TaskCreate.builder().taskId("mine").path("/p").build());
        assertEquals("mine", own.getTaskId());
    }

    @Test
    void savedRequestUsesAbsoluteTimes() throws IOException {
        handler = r -> resp(503, problem(503, "unavailable"));
        MemoryStore store = new MemoryStore();
        Instant before = Instant.now();
        client(fallback(store).build()).enqueue("q1", TaskCreate.builder().path("/p")
                .delaySeconds(3600).expireAfterSeconds(7200).build());
        JsonNode req = onlyRecord(store).request();
        assertFalse(req.has("delay_seconds"));
        assertFalse(req.has("expire_after_seconds"));
        Instant schedule = Instant.parse(req.get("schedule_time").asText());
        Instant expires = Instant.parse(req.get("expires_at").asText());
        assertFalse(schedule.isBefore(before.plusSeconds(3600).minusMillis(1)));
        assertTrue(schedule.isBefore(before.plusSeconds(3601)));
        assertEquals(Duration.ofSeconds(3600), Duration.between(schedule, expires));
        assertTrue(requests.get(0).json().has("delay_seconds"), "the live request stays relative");
    }

    @Test
    void enqueueTasksWholeFailureDefersEveryItem() throws IOException {
        handler = r -> resp(502, "bad gateway");
        MemoryStore store = new MemoryStore();
        QueueConfig cq = QueueConfig.builder()
                .target(Target.builder().baseUrl("https://app.example.com").build()).build();
        List<EnqueueResult> out = client(fallback(store).build()).enqueueTasks("q1",
                Arrays.asList(task(), task(), TaskCreate.builder().taskId("t3").path("/p").build()), cq);
        assertEquals(3, out.size());
        for (EnqueueResult r : out) {
            assertTrue(r.isDeferred());
        }
        assertEquals("t3", out.get(2).getTaskId());
        assertEquals(3, store.records.size());
        assertEquals(3, events.size());
        for (byte[] data : store.records.values()) {
            FallbackRecord rec = FallbackRecord.parse(data);
            assertEquals("https://app.example.com", rec.request().at("/create_queue/target/base_url").asText());
            assertTrue(rec.mayHaveApplied());
        }
        assertThrows(IllegalArgumentException.class, () -> client(fallback(store).build()).enqueueTasks("q1",
                Collections.singletonList(TaskCreate.builder().path("/p").createQueue(new QueueConfig()).build())));
    }

    @Test
    void enqueueTasksRollsBackWhenASaveFails() {
        handler = r -> resp(503, problem(503, "unavailable"));
        AtomicInteger puts = new AtomicInteger();
        MemoryStore store = new MemoryStore() {
            @Override
            public void put(String key, byte[] data) throws IOException {
                if (puts.incrementAndGet() == 3) {
                    throw new StoreFullException("full");
                }
                super.put(key, data);
            }
        };
        PushqException e = assertThrows(PushqException.class, () -> client(fallback(store).build())
                .enqueueTasks("q1", Arrays.asList(task(), task(), task(), task())));
        assertEquals(503, e.getStatus());
        assertTrue(e.getSuppressed()[0] instanceof StoreFullException);
        assertTrue(store.records.isEmpty(), "an exception means nothing was deferred");
        assertTrue(events.isEmpty());
        assertEquals(1, errors.size());
    }

    @Test
    void enqueueTasksDefersPerItemInternalErrorsOnly() throws IOException {
        handler = r -> resp(200, "{\"results\":["
                + "{\"index\":0,\"task\":" + taskJson("a") + "},"
                + "{\"index\":1,\"error\":{\"code\":\"internal\",\"detail\":\"boom\"}},"
                + "{\"index\":2,\"error\":{\"code\":\"invalid_argument\",\"detail\":\"bad\"}}]}");
        MemoryStore store = new MemoryStore();
        List<EnqueueResult> out = client(fallback(store).build()).enqueueTasks("q1",
                Arrays.asList(task(), task(), task()));
        assertEquals(EnqueueResult.Status.CREATED, out.get(0).getStatus());
        assertEquals(EnqueueResult.Status.DEFERRED, out.get(1).getStatus());
        assertEquals(EnqueueResult.Status.ERROR, out.get(2).getStatus());
        assertEquals("invalid_argument", out.get(2).getBatchError().getCode());
        FallbackRecord rec = onlyRecord(store);
        assertEquals(out.get(1).getTaskId(), rec.taskId());
        assertTrue(rec.mayHaveApplied());
        assertEquals(requests.get(0).json().at("/tasks/1"), rec.request());
    }

    // ================================================================== flusher

    @Test
    void flushDeliversAndSendsTheStoredBody() throws IOException {
        MemoryStore store = new MemoryStore();
        String key = seed(store, "t1");
        JsonNode stored = FallbackRecord.parse(store.records.get(key)).request();
        handler = r -> resp(201, taskJson("t1"));
        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(1, rep.getDelivered());
        assertEquals(0, rep.getRemaining());
        assertTrue(store.records.isEmpty());
        assertTrue(store.locks.isEmpty());
        assertEquals(1, requests.size(), "one attempt, no retry loop");
        assertEquals("/v1/queues/q1/tasks", requests.get(0).path);
        assertEquals(stored, requests.get(0).json());
        assertEquals(Boolean.FALSE, deliveredAlreadyExisted.get("t1"));
    }

    @Test
    void flushSkipsRecordsClaimedByOthers() {
        MemoryStore store = new MemoryStore();
        String key = seed(store, "t1");
        store.tryClaim(key, "someone-else", Duration.ofSeconds(60));
        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(0, requests.size());
        assertEquals(1, rep.getRemaining());
        assertEquals("someone-else", store.locks.get(key).getOwner());

        store.locks.put(key, new FallbackLock("someone-else", Instant.now().minusSeconds(1)));
        handler = r -> resp(201, taskJson("t1"));
        assertEquals(1, client(fallback(store).build()).flush().getDelivered(), "expired claims are taken over");
    }

    @Test
    void flushSkipsMissingUnreadableAndForeignRecords() throws IOException {
        MemoryStore store = new MemoryStore();
        store.ghostKey = true;
        store.records.put("bad", "not json".getBytes(StandardCharsets.UTF_8));
        ObjectNode v2 = (ObjectNode) Json.MAPPER.readTree(FallbackRecordTest.fixture("record-v1.json"));
        v2.put("v", 2);
        store.records.put("v2", Json.MAPPER.writeValueAsBytes(v2));
        seed(store, "http://other-server:8080", "foreign", Instant.now(), false, null);

        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(0, requests.size());
        assertEquals(2, rep.getErrors());
        assertEquals(2, errors.size());
        assertEquals(4, rep.getRemaining());
        assertEquals(3, store.records.size(), "nothing is deleted");
        assertTrue(store.locks.isEmpty(), "every claim is released");
    }

    @Test
    void flushDropsExpiredAndTooOldRecords() {
        MemoryStore store = new MemoryStore();
        ObjectNode expired = Json.MAPPER.createObjectNode().put("expires_at", "2020-01-01T00:00:00Z");
        seed(store, baseUrl, "expired", Instant.now(), false, expired);
        seed(store, baseUrl, "old", Instant.now().minus(Duration.ofHours(25)), false, null);
        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(2, rep.getDropped());
        assertEquals(0, requests.size());
        assertTrue(store.records.isEmpty());
        assertTrue(events.contains("dropped:expired:expired"));
        assertTrue(events.contains("dropped:old:max_age"));

        seed(store, baseUrl, "young", Instant.now().minus(Duration.ofMinutes(10)), false, null);
        client(fallback(store).maxAge(Duration.ofMinutes(5)).build()).flush();
        assertTrue(events.contains("dropped:young:max_age"));
    }

    @Test
    void dedupGuardLooksForTheTaskFirst() {
        MemoryStore store = new MemoryStore();
        seed(store, baseUrl, "exists", Instant.now().minusSeconds(10), true, null);
        handler = r -> r.method.equals("GET") ? resp(200, taskJson("exists")) : resp(500, "unexpected");
        Pushq c = client(fallback(store).dedupCheckAfter(Duration.ofSeconds(1)).build());
        assertEquals(1, c.flush().getDelivered());
        assertEquals(1, requests.size());
        assertEquals("GET", requests.get(0).method);
        assertEquals("/v1/queues/q1/tasks/exists", requests.get(0).path);
        assertEquals(Boolean.TRUE, deliveredAlreadyExisted.get("exists"));

        requests.clear();
        seed(store, baseUrl, "missing", Instant.now().minusSeconds(10), true, null);
        handler = r -> r.method.equals("GET") ? resp(404, problem(404, "not_found")) : resp(201, taskJson("missing"));
        assertEquals(1, c.flush().getDelivered());
        assertEquals(Arrays.asList("GET", "POST"), Arrays.asList(requests.get(0).method, requests.get(1).method));
        assertEquals(Boolean.FALSE, deliveredAlreadyExisted.get("missing"));

        // A failing lookup is a send failure: the record stays, the pass stops.
        requests.clear();
        String k = seed(store, baseUrl, "down", Instant.now().minusSeconds(10), true, null);
        handler = r -> resp(503, problem(503, "unavailable"));
        assertEquals(1, c.flush().getRemaining());
        assertEquals(1, requests.size());
        assertTrue(store.records.containsKey(k));
        store.records.clear();

        // Not past dedupCheckAfter: no GET.
        requests.clear();
        seed(store, baseUrl, "fresh", Instant.now(), true, null);
        handler = r -> resp(201, taskJson("fresh"));
        assertEquals(1, client(fallback(store).build()).flush().getDelivered());
        assertEquals(1, requests.size());
        assertEquals("POST", requests.get(0).method);
    }

    @Test
    void conflictMeansAlreadyDelivered() {
        MemoryStore store = new MemoryStore();
        seed(store, "t1");
        handler = r -> r.method.equals("POST") ? resp(409, problem(409, "already_exists")) : resp(200, taskJson("t1"));
        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(1, rep.getDelivered());
        assertTrue(store.records.isEmpty());
        assertEquals(Boolean.TRUE, deliveredAlreadyExisted.get("t1"));
    }

    @Test
    void deferrableFailureUpdatesTheRecordAndStopsThePass() throws IOException {
        MemoryStore store = new MemoryStore();
        seed(store, "t1");
        seed(store, "t2");
        handler = r -> resp(503, problem(503, "unavailable"));
        FlushReport rep = client(fallback(store).build()).flush();
        assertEquals(1, requests.size(), "pushq is down: stop after the first failure");
        assertEquals(2, rep.getRemaining());
        assertEquals(0, rep.getErrors());
        assertTrue(store.locks.isEmpty());
        String sentId = requests.get(0).json().get("task_id").asText();
        FallbackRecord updated = FallbackRecord.parse(store.records.get(FallbackRecord.key(baseUrl, "q1", sentId)));
        assertEquals(2, updated.attempts());
        assertTrue(updated.mayHaveApplied());
        assertTrue(updated.lastError().startsWith("503"));
    }

    @Test
    void connectionRefusedKeepsMayHaveAppliedFalse() throws IOException {
        MemoryStore store = new MemoryStore();
        String url = "http://127.0.0.1:" + PushqServer.freePort();
        String key = seed(store, url, "t1", Instant.now(), false, null);
        FlushReport rep = client(fallback(store).build(), TINY, url).flush();
        assertEquals(1, rep.getRemaining());
        FallbackRecord r = FallbackRecord.parse(store.records.get(key));
        assertEquals(2, r.attempts());
        assertFalse(r.mayHaveApplied());
        assertTrue(r.lastError().contains("ConnectException"), r.lastError());
    }

    @Test
    void unauthorizedAndUnknownFailuresKeepRecordsAndStop() {
        for (int status : new int[]{401, 403, 501}) {
            MemoryStore store = new MemoryStore();
            seed(store, "t1");
            seed(store, "t2");
            requests.clear();
            errors.clear();
            handler = r -> resp(status, problem(status, "nope"));
            FlushReport rep = client(fallback(store).build()).flush();
            assertEquals(1, requests.size(), "status " + status);
            assertEquals(2, store.records.size());
            assertEquals(1, rep.getErrors());
            assertEquals(status, ((PushqException) errors.get(0)).getStatus());
        }
    }

    @Test
    void otherClientErrorsDropTheRecord() {
        MemoryStore store = new MemoryStore();
        seed(store, "t1");
        seed(store, "t2");
        handler = r -> r.body.length > 0 && new String(r.body, StandardCharsets.UTF_8).contains("t1")
                ? resp(400, problem(400, "invalid_argument")) : resp(404, problem(404, "not_found"));
        AtomicReference<Exception> dropErr = new AtomicReference<>();
        List<String> reasons = Collections.synchronizedList(new ArrayList<>());
        Pushq c = client(fallback(store).onDropped((info, reason, err) -> {
            reasons.add(reason);
            dropErr.set(err);
        }).build());
        FlushReport rep = c.flush();
        assertEquals(2, rep.getDropped());
        assertTrue(store.records.isEmpty());
        Collections.sort(reasons);
        assertEquals(Arrays.asList("rejected: invalid_argument", "rejected: not_found"), reasons);
        assertTrue(dropErr.get() instanceof PushqException);
    }

    @Test
    void callbackExceptionsAreIgnored() {
        MemoryStore store = new MemoryStore();
        seed(store, "t1");
        handler = r -> resp(201, taskJson("t1"));
        Pushq c = client(Fallback.builder(store).autoFlush(false)
                .onDelivered((i, t, a) -> {
                    throw new IllegalStateException("callback bug");
                }).build());
        assertEquals(1, c.flush().getDelivered());

        handler = r -> resp(503, problem(503, "unavailable"));
        Pushq c2 = client(Fallback.builder(store).autoFlush(false)
                .onDeferred((i, e) -> {
                    throw new IllegalStateException("callback bug");
                }).build());
        assertTrue(c2.enqueue("q1", task()).isDeferred());
    }

    @Test
    void concurrentFlushesInOneClientSendEachRecordOnce() throws Exception {
        MemoryStore store = new MemoryStore();
        for (int i = 0; i < 6; i++) {
            seed(store, "t" + i);
        }
        handler = r -> new Resp(201, taskJson("x"), 50);
        Pushq c = client(fallback(store).build());
        List<Thread> threads = new ArrayList<>();
        List<FlushReport> reports = new CopyOnWriteArrayList<>();
        for (int i = 0; i < 3; i++) {
            Thread t = new Thread(() -> reports.add(c.flush()));
            threads.add(t);
            t.start();
        }
        for (Thread t : threads) {
            t.join(10_000);
        }
        assertEquals(6, posts());
        assertEquals(6, reports.stream().mapToInt(FlushReport::getDelivered).sum());
        assertTrue(store.records.isEmpty());
    }

    @Test
    void backgroundFlusherRecoversAtStartupAndAfterDeferral() throws Exception {
        MemoryStore store = new MemoryStore();
        seed(store, "startup");
        handler = r -> resp(201, taskJson("x"));
        Pushq c = client(fallback(store).autoFlush(true).pollInterval(Duration.ZERO).build());
        // The record is deleted before onDelivered runs: wait for both.
        waitUntil(() -> store.records.isEmpty() && events.contains("delivered:startup"), 5000);
        assertTrue(events.contains("delivered:startup"));

        handler = r -> resp(503, problem(503, "unavailable"));
        EnqueueResult r = c.enqueue("q1", task());
        assertTrue(r.isDeferred());
        handler = req -> resp(201, taskJson("x"));
        waitUntil(() -> store.records.isEmpty() && events.contains("delivered:" + r.getTaskId()), 5000);
        assertTrue(events.contains("delivered:" + r.getTaskId()));

        c.close();
        c.close(); // idempotent
        assertTrue(c.isFlusherStopped());
        handler = req -> resp(503, problem(503, "unavailable"));
        assertTrue(c.enqueue("q1", task()).isDeferred());
        int afterEnqueue = requests.size();
        Thread.sleep(1500);
        assertEquals(afterEnqueue, requests.size(), "no background pass after close");
        assertEquals(1, c.pendingCount());

        handler = req -> resp(201, taskJson("x"));
        assertEquals(1, c.flush().getDelivered(), "explicit flush still works after close");
    }

    @Test
    void backgroundFlusherBacksOffWhilePushqIsDown() throws Exception {
        MemoryStore store = new MemoryStore();
        handler = r -> resp(503, problem(503, "unavailable"));
        Pushq c = client(fallback(store).autoFlush(true).pollInterval(Duration.ofSeconds(60)).build(),
                RetryPolicy.NONE, baseUrl);
        assertTrue(c.enqueue("q1", task()).isDeferred());
        Thread.sleep(4500);
        // enqueue (1) + passes at ~1s, ~2s, ~4s after it: backoff, not a hot loop.
        long n = posts();
        assertTrue(n >= 3 && n <= 5, "posts: " + n);
        handler = r -> resp(201, taskJson("x"));
        waitUntil(store.records::isEmpty, 10_000);
    }

    @Test
    void fallbackOptionsValidate() {
        MemoryStore store = new MemoryStore();
        assertThrows(NullPointerException.class, () -> Fallback.builder(null));
        assertThrows(IllegalArgumentException.class, () -> Fallback.builder(store).maxAge(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> Fallback.builder(store).pollInterval(Duration.ofSeconds(-1)));
        Fallback f = Fallback.builder(store).build();
        assertEquals(Duration.ofHours(24), f.getMaxAge());
        assertEquals(Duration.ofSeconds(60), f.getPollInterval());
        assertEquals(Duration.ofMinutes(50), f.getDedupCheckAfter());
        assertTrue(f.isAutoFlush());
    }
}
