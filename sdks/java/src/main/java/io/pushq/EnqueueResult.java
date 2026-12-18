package io.pushq;

/**
 * Outcome of {@link Pushq#enqueue} (and per item of {@link Pushq#enqueueTasks}).
 *
 * <ul>
 *   <li>{@link Status#CREATED}: pushq accepted the task; {@link #getTask()} is set.</li>
 *   <li>{@link Status#DEFERRED}: pushq was unreachable or failing, so the task
 *       was saved to the fallback store and will be sent later;
 *       {@link #getError()} is the failure that caused it.</li>
 *   <li>{@link Status#ERROR} (only from {@code enqueueTasks}): this item was
 *       rejected and not saved; {@link #getBatchError()} says why (or
 *       {@link #getError()} if saving it to the store failed).</li>
 * </ul>
 */
public final class EnqueueResult {

    /** What happened to the task. */
    public enum Status {
        /** Created in pushq. */
        CREATED,
        /** Saved to the fallback store, to be sent later. */
        DEFERRED,
        /** Rejected (batch items only). */
        ERROR
    }

    private final Status status;
    private final String taskId;
    private final Task task;
    private final PushqException error;
    private final BatchResult.Error batchError;

    private EnqueueResult(Status status, String taskId, Task task, PushqException error,
                          BatchResult.Error batchError) {
        this.status = status;
        this.taskId = taskId;
        this.task = task;
        this.error = error;
        this.batchError = batchError;
    }

    static EnqueueResult created(Task task, String sentTaskId) {
        String id = task != null && task.getId() != null ? task.getId() : sentTaskId;
        return new EnqueueResult(Status.CREATED, id, task, null, null);
    }

    static EnqueueResult deferred(String taskId, PushqException error) {
        return new EnqueueResult(Status.DEFERRED, taskId, null, error, null);
    }

    static EnqueueResult failed(String taskId, BatchResult.Error batchError, PushqException error) {
        return new EnqueueResult(Status.ERROR, taskId, null, error, batchError);
    }

    public Status getStatus() {
        return status;
    }

    /** Shorthand for {@code getStatus() == Status.CREATED}. */
    public boolean isCreated() {
        return status == Status.CREATED;
    }

    /** Shorthand for {@code getStatus() == Status.DEFERRED}. */
    public boolean isDeferred() {
        return status == Status.DEFERRED;
    }

    /** The task's ID: always set, also for deferred tasks. */
    public String getTaskId() {
        return taskId;
    }

    /** The created task ({@link Status#CREATED} only), else null. */
    public Task getTask() {
        return task;
    }

    /**
     * For {@link Status#DEFERRED}, the pushq failure that caused the deferral.
     * For {@link Status#ERROR}, set only when the item should have been
     * deferred but saving it failed (the store error is attached as
     * suppressed). Otherwise null.
     */
    public PushqException getError() {
        return error;
    }

    /** For {@link Status#ERROR}, the per-item error pushq returned; else null. */
    public BatchResult.Error getBatchError() {
        return batchError;
    }

    @Override
    public String toString() {
        return "EnqueueResult{status=" + status + ", taskId=" + taskId + "}";
    }
}
