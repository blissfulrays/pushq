package io.pushq;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.http.HttpResponse;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Saves deferred tasks to the {@link Fallback} store and sends them later
 * (one pass = {@link Pushq#flush()}), optionally from a background daemon thread.
 */
final class FallbackFlusher {

    static final Duration LEASE = Duration.ofSeconds(60);
    static final int MAX_PER_PASS = 500;
    private static final long FIRST_RETRY_MS = 1000;
    private static final long DEFAULT_BACKOFF_CAP_MS = 60_000;
    private static final SecureRandom RANDOM = new SecureRandom();

    private enum Outcome { DELIVERED, DROPPED, SKIPPED, ERROR, STOP_DEFERRABLE, STOP_ERROR, STOP }

    private final Pushq client;
    private final Fallback cfg;
    private final FallbackStore store;
    private final String owner;
    private final ReentrantLock passLock = new ReentrantLock();
    private final ScheduledExecutorService exec;
    private volatile Thread flusherThread;
    private volatile boolean closed;

    // Guarded by this.
    private ScheduledFuture<?> next;
    private long nextAtNanos;
    private int backoffStep;

    FallbackFlusher(Pushq client, Fallback cfg) {
        this.client = client;
        this.cfg = cfg;
        this.store = cfg.getStore();
        byte[] b = new byte[8];
        RANDOM.nextBytes(b);
        StringBuilder sb = new StringBuilder(16);
        for (byte x : b) {
            sb.append(String.format("%02x", x & 0xFF));
        }
        this.owner = sb.toString();
        if (cfg.isAutoFlush()) {
            ScheduledThreadPoolExecutor e = new ScheduledThreadPoolExecutor(1, r -> {
                Thread t = new Thread(r, "pushq-fallback-flusher");
                t.setDaemon(true); // never keeps the JVM alive on its own
                flusherThread = t;
                return t;
            });
            e.setRemoveOnCancelPolicy(true);
            this.exec = e;
        } else {
            this.exec = null;
        }
    }

    FallbackStore store() {
        return store;
    }

    String owner() {
        return owner;
    }

    /** Startup recovery: a pass right away. */
    void start() {
        schedule(0);
    }

    // ------------------------------------------------------------------ deferral

    /**
     * Saves {@code task} and returns it as deferred. If saving fails, throws
     * {@code cause} (single enqueue) or returns it as an ERROR item (batch),
     * with the store error attached as suppressed.
     */
    EnqueueResult defer(String queue, TaskCreate task, QueueConfig createQueue, Instant firstAttempt,
                        boolean mayHaveApplied, int attempts, PushqException cause, boolean batch,
                        BatchResult.Error batchError) {
        DeferredTaskInfo info;
        try {
            info = save(queue, task, createQueue, firstAttempt, mayHaveApplied, attempts, cause);
        } catch (IOException | RuntimeException storeError) {
            cause.addSuppressed(storeError);
            reportError(storeError);
            if (!batch) {
                throw cause;
            }
            return EnqueueResult.failed(task.getTaskId(), batchError, cause);
        }
        announce(info, cause);
        schedule(FIRST_RETRY_MS);
        return EnqueueResult.deferred(task.getTaskId(), cause);
    }

    /**
     * Saves every task of a batch whose whole request failed. All or nothing:
     * if one save fails, the records already saved by this call are deleted
     * and {@code cause} is thrown (store error attached as suppressed).
     */
    List<EnqueueResult> deferAll(String queue, List<TaskCreate> tasks, QueueConfig createQueue,
                                 Instant firstAttempt, boolean mayHaveApplied, int attempts,
                                 PushqException cause) {
        List<DeferredTaskInfo> saved = new ArrayList<>(tasks.size());
        for (TaskCreate t : tasks) {
            try {
                saved.add(save(queue, t, createQueue, firstAttempt, mayHaveApplied, attempts, cause));
            } catch (IOException | RuntimeException storeError) {
                for (DeferredTaskInfo info : saved) {
                    try {
                        store.delete(info.getKey());
                    } catch (IOException | RuntimeException rollbackError) {
                        storeError.addSuppressed(rollbackError);
                    }
                }
                cause.addSuppressed(storeError);
                reportError(storeError);
                throw cause;
            }
        }
        List<EnqueueResult> out = new ArrayList<>(saved.size());
        for (DeferredTaskInfo info : saved) {
            announce(info, cause);
            out.add(EnqueueResult.deferred(info.getTaskId(), cause));
        }
        schedule(FIRST_RETRY_MS);
        return out;
    }

    private DeferredTaskInfo save(String queue, TaskCreate task, QueueConfig createQueue, Instant firstAttempt,
                                  boolean mayHaveApplied, int attempts, PushqException cause)
            throws IOException {
        String taskId = task.getTaskId();
        String key = FallbackRecord.key(client.getBaseUrl(), queue, taskId);
        ObjectNode request = Pushq.taskRequestBody(task, createQueue);
        FallbackRecord.absolutize(request, firstAttempt);
        FallbackRecord rec = FallbackRecord.create(client.getBaseUrl(), queue, taskId, request, Instant.now(),
                mayHaveApplied, attempts, FallbackRecord.describe(cause));
        store.put(key, rec.toBytes());
        return rec.info(key);
    }

    private void announce(DeferredTaskInfo info, PushqException cause) {
        Fallback.DeferredListener l = cfg.onDeferred();
        if (l != null) {
            try {
                l.onDeferred(info, cause);
            } catch (RuntimeException ignored) {
                // Callback errors never affect the SDK.
            }
        }
    }

    // --------------------------------------------------------------------- flush

    /** One pass over the store; passes of one client never overlap. */
    FlushReport flush(boolean background) {
        passLock.lock();
        try {
            return pass(background);
        } finally {
            passLock.unlock();
        }
    }

    private FlushReport pass(boolean background) {
        List<String> keys;
        try {
            keys = store.list();
        } catch (IOException | RuntimeException e) {
            reportError(e);
            return new FlushReport(0, 0, 0, 1, false);
        }
        int delivered = 0;
        int dropped = 0;
        int errors = 0;
        boolean stoppedOnFailure = false;
        int n = Math.min(keys.size(), MAX_PER_PASS);
        loop:
        for (int i = 0; i < n; i++) {
            if ((background && closed) || Thread.currentThread().isInterrupted()) {
                break;
            }
            switch (process(keys.get(i))) {
                case DELIVERED:
                    delivered++;
                    break;
                case DROPPED:
                    dropped++;
                    break;
                case ERROR:
                    errors++;
                    break;
                case STOP_DEFERRABLE:
                    stoppedOnFailure = true;
                    break loop;
                case STOP_ERROR:
                    errors++;
                    break loop;
                case STOP:
                    break loop;
                default:
                    break;
            }
        }
        return new FlushReport(delivered, dropped, Math.max(0, keys.size() - delivered - dropped), errors,
                stoppedOnFailure);
    }

    private Outcome process(String key) {
        boolean claimed;
        try {
            claimed = store.tryClaim(key, owner, LEASE);
        } catch (IOException | RuntimeException e) {
            reportError(e);
            return Outcome.ERROR;
        }
        if (!claimed) {
            return Outcome.SKIPPED;
        }
        boolean deleted = false;
        try {
            byte[] data = store.get(key);
            if (data == null) {
                return Outcome.SKIPPED;
            }
            FallbackRecord rec;
            try {
                rec = FallbackRecord.parse(data);
            } catch (IOException e) {
                reportError(new IOException("pushq: skipping unreadable fallback record " + key + ": "
                        + e.getMessage(), e));
                return Outcome.ERROR;
            }
            if (!rec.baseUrl().equals(client.getBaseUrl())) {
                return Outcome.SKIPPED; // another server's record
            }
            DeferredTaskInfo info = rec.info(key);
            Instant now = Instant.now();
            Instant expiresAt = rec.expiresAt();
            if (expiresAt != null && !expiresAt.isAfter(now)) {
                store.delete(key);
                deleted = true;
                dropped(info, "expired", null);
                return Outcome.DROPPED;
            }
            Duration age = Duration.between(rec.savedAt(), now);
            if (age.compareTo(cfg.getMaxAge()) > 0) {
                store.delete(key);
                deleted = true;
                dropped(info, "max_age", null);
                return Outcome.DROPPED;
            }
            String taskPath = client.taskPath(rec.queue(), rec.taskId());

            if (rec.mayHaveApplied() && age.compareTo(cfg.getDedupCheckAfter()) > 0) {
                // Past the server's dedup window a re-send could create a
                // second copy, so look for the first one.
                HttpResponse<byte[]> resp;
                try {
                    resp = client.sendOnce("GET", taskPath, null);
                } catch (IOException e) {
                    return failed(key, rec, transport(e), !Pushq.definitelyNotSent(e));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return Outcome.STOP;
                }
                int s = resp.statusCode();
                if (s == 200) {
                    Task task = parseTask(resp);
                    store.delete(key);
                    deleted = true;
                    delivered(info, task, true);
                    return Outcome.DELIVERED;
                }
                if (s != 404) {
                    PushqException err = Pushq.toException(resp);
                    if (deferrableStatus(s)) {
                        return failed(key, rec, err, s != 429);
                    }
                    reportError(err);
                    // 401/403 and unknown failures stop the pass; another
                    // 4xx on a lookup keeps the record (never dropped on a GET).
                    return s / 100 == 4 && s != 401 && s != 403 ? Outcome.ERROR : Outcome.STOP_ERROR;
                }
            }

            HttpResponse<byte[]> resp;
            try {
                resp = client.sendOnce("POST", client.queuePath(rec.queue()) + "/tasks",
                        Json.MAPPER.writeValueAsBytes(rec.request()));
            } catch (IOException e) {
                return failed(key, rec, transport(e), !Pushq.definitelyNotSent(e));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Outcome.STOP;
            }
            int s = resp.statusCode();
            if (s / 100 == 2) {
                Task task = parseTask(resp);
                store.delete(key);
                deleted = true;
                delivered(info, task, false);
                return Outcome.DELIVERED;
            }
            PushqException err = Pushq.toException(resp);
            if (s == 409 && err.isCode("already_exists")) {
                Task task = null;
                try {
                    HttpResponse<byte[]> got = client.sendOnce("GET", taskPath, null);
                    if (got.statusCode() == 200) {
                        task = parseTask(got);
                    }
                } catch (IOException e) {
                    // Delivered either way; the task just isn't available.
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                store.delete(key);
                deleted = true;
                delivered(info, task, true);
                return Outcome.DELIVERED;
            }
            if (deferrableStatus(s)) {
                return failed(key, rec, err, s != 429);
            }
            if (s == 401 || s == 403) {
                reportError(err); // configuration problem: keep the record
                return Outcome.STOP_ERROR;
            }
            if (s / 100 == 4) {
                store.delete(key);
                deleted = true;
                dropped(info, "rejected: " + (err.getCode() != null ? err.getCode() : String.valueOf(s)), err);
                return Outcome.DROPPED;
            }
            reportError(err); // unexpected status: keep the record
            return Outcome.STOP_ERROR;
        } catch (IOException | RuntimeException e) {
            reportError(e);
            return Outcome.ERROR;
        } finally {
            if (!deleted) {
                try {
                    store.release(key, owner);
                } catch (IOException | RuntimeException ignored) {
                    // The lease runs out on its own.
                }
            }
        }
    }

    /** pushq is still down: remember the attempt and stop the pass. */
    private Outcome failed(String key, FallbackRecord rec, PushqException err, boolean couldHaveReached)
            throws IOException {
        rec.recordFailure(FallbackRecord.describe(err), couldHaveReached);
        store.put(key, rec.toBytes());
        return Outcome.STOP_DEFERRABLE;
    }

    private static boolean deferrableStatus(int s) {
        return s == 429 || s == 500 || s == 502 || s == 503 || s == 504;
    }

    private static PushqException transport(IOException e) {
        return new PushqException("request failed: " + e.getMessage(), e);
    }

    private static Task parseTask(HttpResponse<byte[]> resp) {
        try {
            byte[] body = resp.body();
            return body == null || body.length == 0 ? null : Json.MAPPER.readValue(body, Task.class);
        } catch (IOException e) {
            return null;
        }
    }

    private void delivered(DeferredTaskInfo info, Task task, boolean alreadyExisted) {
        Fallback.DeliveredListener l = cfg.onDelivered();
        if (l != null) {
            try {
                l.onDelivered(info, task, alreadyExisted);
            } catch (RuntimeException ignored) {
                // Callback errors never affect the SDK.
            }
        }
    }

    private void dropped(DeferredTaskInfo info, String reason, Exception error) {
        Fallback.DroppedListener l = cfg.onDropped();
        if (l != null) {
            try {
                l.onDropped(info, reason, error);
            } catch (RuntimeException ignored) {
                // Callback errors never affect the SDK.
            }
        }
    }

    void reportError(Exception error) {
        Fallback.ErrorListener l = cfg.onError();
        if (l != null) {
            try {
                l.onError(error);
            } catch (RuntimeException ignored) {
                // Callback errors never affect the SDK.
            }
        }
    }

    // ---------------------------------------------------------------- background

    /** Run a background pass in {@code delayMs}, unless one is already due sooner. */
    private synchronized void schedule(long delayMs) {
        if (exec == null || closed) {
            return;
        }
        long at = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs);
        if (next != null && !next.isDone()) {
            if (nextAtNanos - at <= 0) {
                return;
            }
            next.cancel(false);
        }
        try {
            next = exec.schedule(this::backgroundPass, delayMs, TimeUnit.MILLISECONDS);
            nextAtNanos = at;
        } catch (RejectedExecutionException shutDown) {
            next = null;
        }
    }

    private void backgroundPass() {
        synchronized (this) {
            next = null; // a deferral during this pass schedules a fresh one
        }
        if (closed) {
            return;
        }
        FlushReport report = null;
        try {
            report = flush(true);
        } catch (RuntimeException e) {
            reportError(e);
        }
        if (closed) {
            return;
        }
        long poll = cfg.getPollInterval().toMillis();
        long delay;
        synchronized (this) {
            if (report != null && report.stoppedOnFailure() && report.getRemaining() > 0) {
                long cap = poll > 0 ? poll : DEFAULT_BACKOFF_CAP_MS;
                delay = Math.min(cap, FIRST_RETRY_MS << Math.min(backoffStep, 20));
                backoffStep++;
            } else {
                backoffStep = 0;
                delay = poll > 0 ? poll : -1;
            }
        }
        if (delay >= 0) {
            schedule(delay);
        }
    }

    /** Stop background passes, letting a record in progress finish. */
    void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (exec == null) {
            return;
        }
        synchronized (this) {
            if (next != null) {
                next.cancel(false);
                next = null;
            }
        }
        exec.shutdown();
        if (Thread.currentThread() == flusherThread) {
            return; // called from a callback on the flusher thread itself
        }
        try {
            exec.awaitTermination(client.timeout().toMillis() + 10_000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** For tests: whether the background thread has stopped. */
    boolean isTerminated() {
        return exec == null || exec.isTerminated();
    }
}
