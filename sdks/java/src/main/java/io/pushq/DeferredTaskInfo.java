package io.pushq;

import java.time.Instant;

/** Describes a task kept in a {@link FallbackStore}; passed to the {@link Fallback} callbacks. */
public final class DeferredTaskInfo {

    private final String queue;
    private final String taskId;
    private final Instant savedAt;
    private final int attempts;
    private final String key;

    DeferredTaskInfo(String queue, String taskId, Instant savedAt, int attempts, String key) {
        this.queue = queue;
        this.taskId = taskId;
        this.savedAt = savedAt;
        this.attempts = attempts;
        this.key = key;
    }

    /** The queue the task is for. */
    public String getQueue() {
        return queue;
    }

    /** The task's ID (client-generated UUIDv7 unless the caller set one). */
    public String getTaskId() {
        return taskId;
    }

    /** When the task was first saved to the store. */
    public Instant getSavedAt() {
        return savedAt;
    }

    /** HTTP attempts made so far to create the task (by enqueue and by later flushes). */
    public int getAttempts() {
        return attempts;
    }

    /** The record's key in the store. */
    public String getKey() {
        return key;
    }

    @Override
    public String toString() {
        return "DeferredTaskInfo{queue=" + queue + ", taskId=" + taskId + ", savedAt=" + savedAt
                + ", attempts=" + attempts + ", key=" + key + "}";
    }
}
