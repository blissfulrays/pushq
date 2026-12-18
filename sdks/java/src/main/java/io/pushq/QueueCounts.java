package io.pushq;

import com.fasterxml.jackson.annotation.JsonProperty;

/** How many queues are in each run state; see {@link Pushq#countQueues()}. */
public final class QueueCounts {

    @JsonProperty("total")
    private long total;

    @JsonProperty("running")
    private long running;

    @JsonProperty("paused")
    private long paused;

    @JsonProperty("disabled")
    private long disabled;

    public QueueCounts() {
    }

    /** All queues: {@code running + paused + disabled}. */
    public long getTotal() {
        return total;
    }

    public long getRunning() {
        return running;
    }

    public long getPaused() {
        return paused;
    }

    public long getDisabled() {
        return disabled;
    }

    @Override
    public String toString() {
        return "QueueCounts{total=" + total + ", running=" + running + ", paused=" + paused
                + ", disabled=" + disabled + "}";
    }
}
