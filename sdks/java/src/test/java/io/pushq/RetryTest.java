package io.pushq;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Authenticator;
import java.net.ConnectException;
import java.net.CookieHandler;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Automatic retry behaviour against a scripted {@link HttpServer} stub. */
class RetryTest {

    private static final Pattern UUID7 =
            Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$");
    private static final Pattern SERVER_TASK_ID = Pattern.compile("^[A-Za-z0-9_-]{1,500}$");

    private static final RetryPolicy FAST = RetryPolicy.builder()
            .initialDelay(Duration.ofMillis(1))
            .maxDelay(Duration.ofMillis(5))
            .maxElapsed(Duration.ofSeconds(5))
            .build();

    private static final String QUEUE_JSON = "{\"name\":\"q1\",\"state\":\"running\"}";
    private static final ObjectMapper mapper = new ObjectMapper();

    static String taskJson(String id) {
        return "{\"id\":\"" + id + "\",\"queue\":\"q1\",\"state\":\"pending\"}";
    }

    static String problem(int status, String code) {
        return "{\"status\":" + status + ",\"code\":\"" + code + "\",\"detail\":\"" + code + "\"}";
    }

    /** One request the stub received. */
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
            return mapper.readTree(body);
        }
    }

    /** One scripted response. */
    static final class Resp {
        final int status;
        final String body;
        final String retryAfter;

        Resp(int status, String body, String retryAfter) {
            this.status = status;
            this.body = body;
            this.retryAfter = retryAfter;
        }
    }

    static Resp resp(int status, String body) {
        return new Resp(status, body, null);
    }

    private HttpServer server;
    private String baseUrl;
    private final Deque<Resp> script = new ArrayDeque<>();
    private final List<Req> requests = Collections.synchronizedList(new ArrayList<>());

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        requests.add(new Req(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(),
                exchange.getRequestBody().readAllBytes()));
        Resp r;
        synchronized (script) {
            r = script.isEmpty() ? resp(599, "script exhausted") : script.poll();
        }
        byte[] body = r.body == null ? new byte[0] : r.body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type",
                r.status / 100 == 2 ? "application/json" : "application/problem+json");
        if (r.retryAfter != null) {
            exchange.getResponseHeaders().set("Retry-After", r.retryAfter);
        }
        if (body.length == 0) {
            exchange.sendResponseHeaders(r.status, -1);
        } else {
            exchange.sendResponseHeaders(r.status, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        }
        exchange.close();
    }

    private void script(Resp... responses) {
        synchronized (script) {
            script.addAll(Arrays.asList(responses));
        }
    }

    private Pushq client(RetryPolicy policy) {
        return Pushq.builder().baseUrl(baseUrl).timeout(Duration.ofSeconds(5)).retry(policy).build();
    }

    private Pushq client() {
        return client(FAST);
    }

    // ------------------------------------------------------------- basics

    @Test
    void retriesRetryableFailuresThenReturnsResult() {
        script(resp(503, problem(503, "unavailable")), resp(502, "bad gateway"), resp(200, QUEUE_JSON));
        Queue q = client().getQueue("q1");
        assertEquals("q1", q.getName());
        assertEquals(3, requests.size());
    }

    @Test
    void retries500AndGatewayTimeoutOnSafeCalls() {
        script(resp(500, problem(500, "internal")), resp(504, ""), resp(200, QUEUE_JSON));
        assertEquals("q1", client().upsertQueue("q1", new QueueConfig()).getName());
        assertEquals(3, requests.size());
        assertTrue(requests.stream().allMatch(r -> r.method.equals("PUT")));
    }

    @Test
    void neverRetries4xx() {
        script(resp(400, problem(400, "invalid_argument")));
        PushqException e = assertThrows(PushqException.class, () -> client().getQueue("q1"));
        assertEquals(400, e.getStatus());
        assertTrue(e.isCode("invalid_argument"));
        assertEquals(1, requests.size());

        requests.clear();
        script(resp(404, problem(404, "not_found")));
        assertThrows(PushqException.class, () -> client().getQueue("q1"));
        assertEquals(1, requests.size());
    }

    @Test
    void disabledRetryMakesOneAttempt() {
        script(resp(503, problem(503, "unavailable")));
        PushqException e = assertThrows(PushqException.class,
                () -> Pushq.builder().baseUrl(baseUrl).noRetry().build().getQueue("q1"));
        assertEquals(503, e.getStatus());
        assertEquals(1, requests.size());

        requests.clear();
        script(resp(503, problem(503, "unavailable")));
        assertThrows(PushqException.class, () -> client(RetryPolicy.NONE).getQueue("q1"));
        assertEquals(1, requests.size());
        assertFalse(RetryPolicy.NONE.isEnabled());
        assertTrue(RetryPolicy.DEFAULT.isEnabled());
        assertEquals(Duration.ofSeconds(30), RetryPolicy.DEFAULT.getMaxElapsed());
        assertEquals(Duration.ofMillis(500), RetryPolicy.DEFAULT.getInitialDelay());
        assertEquals(Duration.ofSeconds(10), RetryPolicy.DEFAULT.getMaxDelay());
        assertEquals(RetryPolicy.DEFAULT, Pushq.builder().build().getRetryPolicy());
    }

    @Test
    void disabledRetryLeavesTaskIdToTheServer() throws IOException {
        script(resp(201, taskJson("srv")), resp(200, "{\"results\":[]}"));
        Pushq c = client(RetryPolicy.NONE);
        c.createTask("q1", TaskCreate.builder().path("/p").build());
        assertFalse(requests.get(0).json().has("task_id"));
        c.createTasks("q1", Collections.singletonList(TaskCreate.builder().path("/p").build()));
        assertFalse(requests.get(1).json().at("/tasks/0").has("task_id"));
    }

    @Test
    void budgetStopsRetriesAndSurfacesTheLastError() {
        for (int i = 0; i < 1000; i++) {
            script(resp(503, problem(503, "unavailable")));
        }
        script(resp(504, problem(504, "gateway_timeout"))); // never reached
        Pushq c = client(RetryPolicy.builder()
                .initialDelay(Duration.ofMillis(10))
                .maxDelay(Duration.ofMillis(20))
                .maxElapsed(Duration.ofMillis(200))
                .build());
        long t0 = System.nanoTime();
        PushqException e = assertThrows(PushqException.class, () -> c.getQueue("q1"));
        long tookMs = (System.nanoTime() - t0) / 1_000_000;
        assertEquals(503, e.getStatus());
        assertTrue(e.isCode("unavailable"));
        assertTrue(requests.size() > 1, "should have retried");
        assertTrue(tookMs < 2000, "budget should stop retries, took " + tookMs + "ms");
    }

    @Test
    void lastTransportErrorIsSurfacedWhenBudgetRunsOut() throws IOException {
        int port;
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            port = s.getLocalPort();
        }
        Pushq c = Pushq.builder().baseUrl("http://127.0.0.1:" + port).retry(RetryPolicy.builder()
                .initialDelay(Duration.ofMillis(5)).maxDelay(Duration.ofMillis(10))
                .maxElapsed(Duration.ofMillis(100)).build()).build();
        PushqException e = assertThrows(PushqException.class, () -> c.getQueue("q1"));
        assertEquals(0, e.getStatus());
        assertNull(e.getCode());
        assertTrue(Pushq.definitelyNotSent(e.getCause()), "cause: " + e.getCause());
    }

    @Test
    void honoursRetryAfterOn429() {
        script(new Resp(429, problem(429, "resource_exhausted"), "1"), resp(200, QUEUE_JSON));
        long t0 = System.nanoTime();
        assertEquals("q1", client().getQueue("q1").getName());
        long tookMs = (System.nanoTime() - t0) / 1_000_000;
        assertEquals(2, requests.size());
        assertTrue(tookMs >= 900, "Retry-After: 1 must be waited, took " + tookMs + "ms");
    }

    @Test
    void retryAfterBeyondBudgetReturnsThe429() {
        script(new Resp(429, problem(429, "resource_exhausted"), "120"), resp(200, QUEUE_JSON));
        long t0 = System.nanoTime();
        PushqException e = assertThrows(PushqException.class, () -> client().getQueue("q1"));
        assertEquals(429, e.getStatus());
        assertEquals(1, requests.size());
        assertTrue((System.nanoTime() - t0) / 1_000_000 < 2000);
    }

    @Test
    void parsesRetryAfterSecondsAndHttpDates() {
        assertEquals(2_000_000_000L, Pushq.parseRetryAfter("2"));
        assertEquals(0L, Pushq.parseRetryAfter("0"));
        assertNull(Pushq.parseRetryAfter("-1"));
        assertNull(Pushq.parseRetryAfter("soon"));
        String date = DateTimeFormatter.RFC_1123_DATE_TIME.format(
                ZonedDateTime.now(ZoneOffset.UTC).plusSeconds(10));
        long nanos = Pushq.parseRetryAfter(date);
        assertTrue(nanos > 8_000_000_000L && nanos <= 10_000_000_000L, "got " + nanos);
        String past = DateTimeFormatter.RFC_1123_DATE_TIME.format(
                ZonedDateTime.now(ZoneOffset.UTC).minusSeconds(10));
        assertEquals(0L, Pushq.parseRetryAfter(past));
    }

    @Test
    void interruptStopsRetryingImmediately() throws InterruptedException {
        for (int i = 0; i < 100; i++) {
            script(resp(503, problem(503, "unavailable")));
        }
        Pushq c = client(RetryPolicy.builder()
                .initialDelay(Duration.ofSeconds(10)).maxDelay(Duration.ofSeconds(10))
                .maxElapsed(Duration.ofSeconds(60)).build());
        AtomicInteger outcome = new AtomicInteger();
        Thread t = new Thread(() -> {
            try {
                c.getQueue("q1");
                outcome.set(1);
            } catch (PushqException e) {
                boolean ok = e.getCause() instanceof InterruptedException
                        && Thread.currentThread().isInterrupted();
                outcome.set(ok ? 2 : 3);
            }
        });
        t.start();
        long deadline = System.currentTimeMillis() + 5000;
        while (requests.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        Thread.sleep(50);
        t.interrupt();
        t.join(5000);
        assertFalse(t.isAlive(), "interrupt must stop the retry wait");
        assertEquals(2, outcome.get(), "interruption surfaces as PushqException(InterruptedException)");
    }

    // -------------------------------------------------------------- tasks

    @Test
    void createTaskConflictOnRetryReturnsTheExistingTask() throws IOException {
        script(resp(503, problem(503, "unavailable")),
                resp(409, problem(409, "already_exists")),
                resp(200, taskJson("fetched")));
        TaskCreate in = TaskCreate.builder().path("/p").build();
        Task t = client().createTask("q1", in);

        assertEquals("fetched", t.getId());
        assertEquals(3, requests.size());
        String id1 = requests.get(0).json().get("task_id").asText();
        String id2 = requests.get(1).json().get("task_id").asText();
        assertEquals(id1, id2, "every attempt must carry the same task_id");
        assertTrue(UUID7.matcher(id1).matches(), id1);
        assertEquals("GET", requests.get(2).method);
        assertEquals("/v1/queues/q1/tasks/" + id1, requests.get(2).path);
        assertNull(in.getTaskId(), "the caller's TaskCreate must not be mutated");
    }

    @Test
    void createTaskConflictOnFirstAttemptIsAnError() {
        script(resp(409, problem(409, "already_exists")));
        PushqException e = assertThrows(PushqException.class,
                () -> client().createTask("q1", TaskCreate.builder().taskId("dup").path("/p").build()));
        assertEquals(409, e.getStatus());
        assertTrue(e.isCode("already_exists"));
        assertEquals(1, requests.size());
    }

    @Test
    void createTaskConflictOnRetryWithFailingGetReturnsThe409() {
        script(resp(502, ""), resp(409, problem(409, "already_exists")), resp(404, problem(404, "not_found")));
        PushqException e = assertThrows(PushqException.class,
                () -> client().createTask("q1", TaskCreate.builder().path("/p").build()));
        assertEquals(409, e.getStatus());
        assertEquals(3, requests.size());
    }

    @Test
    void conflictAfterOnlyNotSentFailuresIsGenuine() {
        // Refused connections never reached the server, so the 409 is real.
        FlakyHttpClient flaky = new FlakyHttpClient(HttpClient.newHttpClient(), 2);
        Pushq c = Pushq.builder().baseUrl(baseUrl).retry(FAST).httpClient(flaky).build();
        script(resp(409, problem(409, "already_exists")));
        PushqException e = assertThrows(PushqException.class,
                () -> c.createTask("q1", TaskCreate.builder().taskId("dup").path("/p").build()));
        assertEquals(409, e.getStatus());
        assertEquals(1, requests.size(), "no follow-up GET");

        // Same after a 429: the server rejected it without acting.
        requests.clear();
        script(new Resp(429, "", "0"), resp(409, problem(409, "already_exists")));
        assertThrows(PushqException.class,
                () -> client().createTask("q1", TaskCreate.builder().taskId("dup").path("/p").build()));
        assertEquals(2, requests.size());

        requests.clear();
        script(new Resp(429, "", "0"), resp(404, problem(404, "not_found")));
        assertEquals(404, assertThrows(PushqException.class,
                () -> client().deleteTask("q1", "t")).getStatus());

        requests.clear();
        script(new Resp(429, "", "0"), resp(409, problem(409, "already_exists")));
        assertThrows(PushqException.class, () -> client().createQueue("q1", null));
        assertEquals(2, requests.size());

        requests.clear();
        script(new Resp(429, "", "0"),
                resp(200, "{\"results\":[{\"index\":0,\"error\":{\"code\":\"already_exists\"}}]}"));
        List<BatchResult> out = client().createTasks("q1",
                Collections.singletonList(TaskCreate.builder().taskId("d").path("/a").build()));
        assertEquals("already_exists", out.get(0).getError().getCode());
        assertEquals(2, requests.size());
    }

    @Test
    void batchDuplicateIdsOnlyConvertTheFirstOccurrence() {
        script(resp(503, ""),
                resp(200, "{\"results\":["
                        + "{\"index\":0,\"error\":{\"code\":\"already_exists\"}},"
                        + "{\"index\":1,\"error\":{\"code\":\"already_exists\"}}]}"),
                resp(200, taskJson("same")));
        List<BatchResult> out = client().createTasks("q1", Arrays.asList(
                TaskCreate.builder().taskId("same").path("/a").build(),
                TaskCreate.builder().taskId("same").path("/b").build()));
        assertEquals("same", out.get(0).getTask().getId());
        assertEquals("already_exists", out.get(1).getError().getCode());
        assertEquals(3, requests.size(), "only one GET");
    }

    @Test
    void createTaskKeepsCallerTaskIdAndGeneratesOtherwise() throws IOException {
        script(resp(503, ""), resp(201, taskJson("mine")));
        client().createTask("q1", TaskCreate.builder().taskId("mine").path("/p").build());
        assertEquals("mine", requests.get(0).json().get("task_id").asText());
        assertEquals("mine", requests.get(1).json().get("task_id").asText());

        requests.clear();
        script(resp(201, taskJson("x")));
        client().createTask("q1", TaskCreate.builder().taskId("").path("/p").build());
        assertTrue(UUID7.matcher(requests.get(0).json().get("task_id").asText()).matches(),
                "an empty task id is replaced");
    }

    @Test
    void batchRetriesWholeRequestAndResolvesAlreadyExists() throws IOException {
        script(resp(503, ""),
                resp(200, "{\"results\":["
                        + "{\"index\":0,\"error\":{\"code\":\"already_exists\",\"detail\":\"dup\"}},"
                        + "{\"index\":1,\"task\":" + taskJson("new-1") + "},"
                        + "{\"index\":2,\"error\":{\"code\":\"invalid_argument\",\"detail\":\"bad\"}},"
                        + "{\"index\":3,\"error\":{\"code\":\"already_exists\",\"detail\":\"dup\"}}]}"),
                resp(200, taskJson("caller-0")),
                resp(404, problem(404, "not_found")));
        TaskCreate t0 = TaskCreate.builder().taskId("caller-0").path("/a").build();
        TaskCreate t1 = TaskCreate.builder().path("/b").build();
        TaskCreate t2 = TaskCreate.builder().path("/c").build();
        TaskCreate t3 = TaskCreate.builder().path("/d").build();
        List<BatchResult> out = client().createTasks("q1", Arrays.asList(t0, t1, t2, t3));

        assertEquals(2, requests.stream().filter(r -> r.method.equals("POST")).count());
        JsonNode first = requests.get(0).json().get("tasks");
        JsonNode second = requests.get(1).json().get("tasks");
        assertEquals(first, second, "the retried batch must carry the same ids");
        assertEquals("caller-0", first.at("/0/task_id").asText());
        String id3 = first.at("/3/task_id").asText();
        assertTrue(UUID7.matcher(first.at("/1/task_id").asText()).matches());
        assertNull(t1.getTaskId(), "input tasks must not be mutated");

        assertTrue(out.get(0).isSuccess(), "already_exists on a retry means created");
        assertEquals("caller-0", out.get(0).getTask().getId());
        assertEquals(0, out.get(0).getIndex());
        assertEquals("new-1", out.get(1).getTask().getId());
        assertEquals("invalid_argument", out.get(2).getError().getCode());
        assertEquals("already_exists", out.get(3).getError().getCode(), "a failed GET leaves the error");
        assertEquals("/v1/queues/q1/tasks/caller-0", requests.get(2).path);
        assertEquals("/v1/queues/q1/tasks/" + id3, requests.get(3).path);
    }

    @Test
    void batchAlreadyExistsOnFirstAttemptIsLeftAlone() {
        script(resp(200, "{\"results\":[{\"index\":0,\"error\":{\"code\":\"already_exists\",\"detail\":\"dup\"}}]}"));
        List<BatchResult> out = client().createTasks("q1",
                Collections.singletonList(TaskCreate.builder().taskId("d").path("/a").build()));
        assertEquals("already_exists", out.get(0).getError().getCode());
        assertEquals(1, requests.size());
    }

    @Test
    void deleteNotFoundOnRetryIsSuccess() {
        script(resp(503, ""), resp(404, problem(404, "not_found")));
        assertDoesNotThrow(() -> client().deleteTask("q1", "t-1"));
        assertEquals(2, requests.size());

        requests.clear();
        script(resp(504, ""), resp(404, problem(404, "not_found")));
        assertDoesNotThrow(() -> client().deleteQueue("q1"));

        requests.clear();
        script(resp(404, problem(404, "not_found")));
        PushqException e = assertThrows(PushqException.class, () -> client().deleteTask("q1", "t-1"));
        assertEquals(404, e.getStatus());
    }

    @Test
    void createQueueConflictOnRetryReturnsTheQueue() {
        script(resp(502, ""), resp(409, problem(409, "already_exists")), resp(200, QUEUE_JSON));
        assertEquals("q1", client().createQueue("q1", null).getName());
        assertEquals("GET", requests.get(2).method);
        assertEquals("/v1/queues/q1", requests.get(2).path);

        requests.clear();
        script(resp(409, problem(409, "already_exists")));
        assertThrows(PushqException.class, () -> client().createQueue("q1", null));
        assertEquals(1, requests.size());
    }

    // ------------------------------------------------ purge / run exceptions

    @Test
    void purgeAndRunAreNotRetriedOn5xx() {
        script(resp(503, problem(503, "unavailable")));
        assertEquals(503, assertThrows(PushqException.class, () -> client().purgeQueue("q1")).getStatus());
        assertEquals(1, requests.size());

        requests.clear();
        script(resp(500, problem(500, "internal")));
        assertEquals(500, assertThrows(PushqException.class, () -> client().runTask("q1", "t")).getStatus());
        assertEquals(1, requests.size());
    }

    @Test
    void purgeAndRunAreRetriedOn429() {
        script(new Resp(429, "", "0"), resp(202, QUEUE_JSON));
        assertEquals("q1", client().purgeQueue("q1").getName());
        assertEquals(2, requests.size());
    }

    @Test
    void purgeAndRunAreRetriedOnConnectionRefused() {
        FlakyHttpClient flaky = new FlakyHttpClient(HttpClient.newHttpClient(), 2);
        Pushq c = Pushq.builder().baseUrl(baseUrl).retry(FAST).httpClient(flaky).build();
        script(resp(202, QUEUE_JSON), resp(200, taskJson("t")));
        assertEquals("q1", c.purgeQueue("q1").getName());
        assertEquals(3, flaky.calls.get());
        assertEquals(1, requests.size());

        flaky.failuresLeft.set(1);
        assertEquals("t", c.runTask("q1", "t").getId());
        assertEquals(2, requests.size());
    }

    @Test
    void purgeIsNotRetriedOnOtherTransportErrors() {
        FlakyHttpClient flaky = new FlakyHttpClient(HttpClient.newHttpClient(), 1) {
            @Override
            IOException failure() {
                return new IOException("connection reset");
            }
        };
        Pushq c = Pushq.builder().baseUrl(baseUrl).retry(FAST).httpClient(flaky).build();
        PushqException e = assertThrows(PushqException.class, () -> c.purgeQueue("q1"));
        assertEquals(0, e.getStatus());
        assertEquals(1, flaky.calls.get());
    }

    @Test
    void injectedHttpClientIsUsed() {
        FlakyHttpClient counting = new FlakyHttpClient(HttpClient.newHttpClient(), 0);
        script(resp(200, QUEUE_JSON));
        Pushq.builder().baseUrl(baseUrl).httpClient(counting).build().getQueue("q1");
        assertEquals(1, counting.calls.get());
    }

    // -------------------------------------------------------------- uuidv7

    @Test
    void uuid7Format() {
        for (int i = 0; i < 200; i++) {
            String id = Uuid7.generate();
            assertTrue(UUID7.matcher(id).matches(), id);
            assertTrue(SERVER_TASK_ID.matcher(id).matches(), id);
        }
        String id = Uuid7.generate(0x0123456789ABL);
        assertTrue(id.startsWith("01234567-89ab-7"), id);
        assertNotNull(Uuid7.generate());
        assertFalse(Uuid7.generate().equals(Uuid7.generate()));
    }

    // ------------------------------------------------------------- helpers

    /**
     * Delegating {@link HttpClient} whose first {@code failures} sends fail
     * with {@link ConnectException} (connection refused) without touching
     * the network.
     */
    static class FlakyHttpClient extends HttpClient {
        final HttpClient delegate;
        final AtomicInteger failuresLeft;
        final AtomicInteger calls = new AtomicInteger();

        FlakyHttpClient(HttpClient delegate, int failures) {
            this.delegate = delegate;
            this.failuresLeft = new AtomicInteger(failures);
        }

        IOException failure() {
            return new ConnectException("Connection refused");
        }

        @Override
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
                throws IOException, InterruptedException {
            calls.incrementAndGet();
            if (failuresLeft.getAndDecrement() > 0) {
                throw failure();
            }
            return delegate.send(request, handler);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                                                                HttpResponse.BodyHandler<T> handler) {
            return delegate.sendAsync(request, handler);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                                                                HttpResponse.BodyHandler<T> handler,
                                                                HttpResponse.PushPromiseHandler<T> push) {
            return delegate.sendAsync(request, handler, push);
        }

        @Override
        public Optional<CookieHandler> cookieHandler() {
            return delegate.cookieHandler();
        }

        @Override
        public Optional<Duration> connectTimeout() {
            return delegate.connectTimeout();
        }

        @Override
        public Redirect followRedirects() {
            return delegate.followRedirects();
        }

        @Override
        public Optional<ProxySelector> proxy() {
            return delegate.proxy();
        }

        @Override
        public SSLContext sslContext() {
            return delegate.sslContext();
        }

        @Override
        public SSLParameters sslParameters() {
            return delegate.sslParameters();
        }

        @Override
        public Optional<Authenticator> authenticator() {
            return delegate.authenticator();
        }

        @Override
        public Version version() {
            return delegate.version();
        }

        @Override
        public Optional<Executor> executor() {
            return delegate.executor();
        }
    }
}
