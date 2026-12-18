package io.pushq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Fallback store end to end against a real pushq server ({@code PUSHQ_BIN}),
 * run once per store type by the subclasses.
 */
abstract class FallbackE2E {

    static final RetryPolicy FAST = RetryPolicy.builder()
            .initialDelay(Duration.ofMillis(5))
            .maxDelay(Duration.ofMillis(20))
            .maxElapsed(Duration.ofMillis(200))
            .build();

    static PushqServer pushq;
    static Pushq direct;

    /** A fresh, empty store for one test. */
    abstract FallbackStore newStore(String name) throws IOException;

    @BeforeAll
    static void startPushq() throws Exception {
        pushq = PushqServer.start();
        direct = Pushq.builder().baseUrl(pushq.url).noRetry().build();
    }

    @AfterAll
    static void stopPushq() throws InterruptedException {
        if (pushq != null) {
            pushq.close();
        }
    }

    private final Map<String, Boolean> delivered = new ConcurrentHashMap<>();
    private final List<String> dropped = new CopyOnWriteArrayList<>();
    private final List<Exception> errors = new CopyOnWriteArrayList<>();

    private Pushq client(String url, FallbackStore store) {
        return Pushq.builder().baseUrl(url).retry(FAST).timeout(Duration.ofSeconds(5))
                .fallback(Fallback.builder(store).autoFlush(false)
                        .onDelivered((info, task, already) -> delivered.put(info.getTaskId(), already))
                        .onDropped((info, reason, err) -> dropped.add(info.getTaskId() + ":" + reason))
                        .onError(errors::add)
                        .build())
                .build();
    }

    private static String queue(String name) {
        return "java-fb-" + name + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static TaskCreate task() {
        return TaskCreate.builder().url("http://127.0.0.1:9/never").delaySeconds(3600)
                .jsonBody(Collections.singletonMap("k", "v")).build();
    }

    private static List<Task> tasks(String queue) {
        return direct.listTasks(queue, ListTasksParams.builder().pageSize(100).build()).getTasks();
    }

    @Test
    void outageThenRecovery() throws Exception {
        String q = queue("outage");
        direct.createQueue(q, null);
        FallbackStore store = newStore("outage");
        try (PushqServer.Proxy proxy = pushq.proxy(); Pushq c = client(proxy.url, store)) {
            proxy.down.set(true);
            EnqueueResult r = c.enqueue(q, task());
            assertTrue(r.isDeferred());
            assertEquals(1, store.list().size());
            assertEquals(1, c.pendingCount());
            assertEquals(0, tasks(q).size());

            assertEquals(1, c.flush().getRemaining(), "still down: stays");
            proxy.down.set(false);
            FlushReport rep = c.flush();
            assertEquals(1, rep.getDelivered());
            assertEquals(Boolean.FALSE, delivered.get(r.getTaskId()));
            assertEquals(0, store.list().size());
            List<Task> got = tasks(q);
            assertEquals(1, got.size());
            assertEquals(r.getTaskId(), got.get(0).getId());
        }
    }

    @Test
    void lostResponseIsDeliveredExactlyOnce() throws Exception {
        String q = queue("lost");
        direct.createQueue(q, null);
        FallbackStore store = newStore("lost");
        try (PushqServer.Proxy proxy = pushq.proxy(); Pushq c = client(proxy.url, store)) {
            proxy.loseCreates.set(true);
            EnqueueResult r = c.enqueue(q, task());
            assertTrue(r.isDeferred());
            String key = store.list().get(0);
            assertTrue(FallbackRecord.parse(store.get(key)).mayHaveApplied());
            assertEquals(1, tasks(q).size(), "pushq did create it");

            proxy.loseCreates.set(false);
            assertEquals(1, c.flush().getDelivered());
            assertEquals(Boolean.TRUE, delivered.get(r.getTaskId()), "already existed");
            assertEquals(0, store.list().size());
            assertEquals(1, tasks(q).size());
        }
    }

    @Test
    void twoClientsSharingOneStoreDeliverEachTaskOnce() throws Exception {
        String q = queue("shared");
        direct.createQueue(q, null);
        FallbackStore store = newStore("shared");
        try (PushqServer.Proxy proxy = pushq.proxy();
             Pushq a = client(proxy.url, store);
             Pushq b = client(proxy.url, store)) {
            proxy.down.set(true);
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < 12; i++) {
                ids.add((i % 2 == 0 ? a : b).enqueue(q, task()).getTaskId());
            }
            assertEquals(12, store.list().size());
            proxy.down.set(false);
            int creates0 = proxy.creates.get();

            List<FlushReport> reports = new CopyOnWriteArrayList<>();
            List<Thread> threads = new ArrayList<>();
            for (Pushq c : new Pushq[]{a, b}) {
                Thread t = new Thread(() -> reports.add(c.flush()));
                threads.add(t);
                t.start();
            }
            for (Thread t : threads) {
                t.join(30_000);
            }
            // A record skipped because the other client held it is picked up by a later pass.
            a.flush();
            assertEquals(0, store.list().size());
            List<Task> got = tasks(q);
            assertEquals(12, got.size());
            assertEquals(ids, got.stream().map(Task::getId).collect(Collectors.toSet()));
            assertTrue(proxy.creates.get() - creates0 <= 13, "creates: " + (proxy.creates.get() - creates0));
            assertEquals(12, delivered.size());
        }
    }

    @Test
    void crossLanguageFixtureRecordIsDelivered() throws Exception {
        ObjectNode rec = (ObjectNode) Json.MAPPER.readTree(FallbackRecordTest.fixture("record-v1.json"));
        String q = queue("fixture");
        String taskId = UUID.randomUUID().toString();
        rec.put("base_url", pushq.url);
        rec.put("queue", q);
        rec.put("task_id", taskId);
        rec.put("saved_at", FallbackRecord.formatTime(Instant.now()));
        ObjectNode req = (ObjectNode) rec.get("request");
        req.put("task_id", taskId);
        // Keep the fixture's times unless they have passed by the time this runs.
        Instant schedule = Instant.parse(req.get("schedule_time").asText());
        Instant expires = Instant.parse(req.get("expires_at").asText());
        while (schedule.isBefore(Instant.now().plus(Duration.ofMinutes(10)))) {
            schedule = schedule.plus(Duration.ofDays(1));
            expires = expires.plus(Duration.ofDays(1));
        }
        req.put("schedule_time", FallbackRecord.formatTime(schedule));
        req.put("expires_at", FallbackRecord.formatTime(expires));

        FallbackStore store = newStore("fixture");
        store.put(FallbackRecord.key(pushq.url, q, taskId), Json.MAPPER.writeValueAsBytes(rec));
        try (Pushq c = client(pushq.url, store)) {
            FlushReport rep = c.flush();
            assertEquals(1, rep.getDelivered(), "errors: " + errors + " dropped: " + dropped);
        }
        assertEquals(0, store.list().size());
        Task t = direct.getTaskFull(q, taskId);
        assertEquals(taskId, t.getId());
        assertEquals("/hooks/send-welcome", t.getUrl()); // a path, resolved against the queue target
        assertEquals("signup", t.getHeaders().get("X-Source"));
        assertEquals(schedule, t.getScheduleTime());
        assertEquals(expires, t.getExpiresAt());
        assertEquals(Json.MAPPER.readTree("{\"user_id\":42,\"plan\":\"pro\"}"), Json.MAPPER.readTree(t.body()));
        Queue created = direct.getQueue(q);
        assertNotNull(created);
        assertEquals(10.0, created.getRateLimits().getMaxDispatchesPerSecond(), 0.0001);
        assertEquals("https://app.example.com", created.getTarget().getBaseUrl());
    }
}
