package io.pushq;

/** What one {@link Pushq#flush()} pass did. */
public final class FlushReport {

    private final int delivered;
    private final int dropped;
    private final int remaining;
    private final int errors;
    private final boolean stoppedOnFailure;

    FlushReport(int delivered, int dropped, int remaining, int errors, boolean stoppedOnFailure) {
        this.delivered = delivered;
        this.dropped = dropped;
        this.remaining = remaining;
        this.errors = errors;
        this.stoppedOnFailure = stoppedOnFailure;
    }

    /** Records sent to pushq (or found to exist already) and removed from the store. */
    public int getDelivered() {
        return delivered;
    }

    /** Records removed without being sent: expired, too old, or rejected by pushq. */
    public int getDropped() {
        return dropped;
    }

    /** Records still in the store after the pass (as of the pass's listing). */
    public int getRemaining() {
        return remaining;
    }

    /** Store, record or configuration errors met (each also reported to {@code onError}). */
    public int getErrors() {
        return errors;
    }

    /** True if the pass stopped early because pushq was still unreachable or failing. */
    boolean stoppedOnFailure() {
        return stoppedOnFailure;
    }

    @Override
    public String toString() {
        return "FlushReport{delivered=" + delivered + ", dropped=" + dropped + ", remaining=" + remaining
                + ", errors=" + errors + "}";
    }
}
