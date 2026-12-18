package io.pushq;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

/**
 * Where {@link Pushq#enqueue} keeps tasks it could not deliver while pushq was
 * unreachable, until the client sends them later. See {@link Fallback}.
 *
 * <p>Built in: {@link DirectoryStore} (local files) and
 * {@code io.pushq.s3.S3Store} (needs {@code software.amazon.awssdk:s3}). The
 * interface is byte-oriented so a store never depends on SDK types; implement
 * it to keep records anywhere else (a database table, Redis, ...).
 * Implementations must be thread-safe. Several clients, processes and even
 * SDKs in other languages may share one store: records use a common JSON
 * format and {@link #tryClaim} keeps two of them from sending the same record
 * at the same time (and if a claim race is lost anyway, the task ID makes the
 * second send a no-op).
 */
public interface FallbackStore {

    /**
     * Create or replace the record stored under {@code key}.
     *
     * @throws StoreFullException if storing a new record would exceed the store's limits
     * @throws IOException on any other storage failure
     */
    void put(String key, byte[] data) throws IOException;

    /** The record stored under {@code key}, or {@code null} if there is none. */
    byte[] get(String key) throws IOException;

    /** The keys of all stored records (paginating internally if needed). */
    List<String> list() throws IOException;

    /** Delete the record and its lock, if any. Deleting a missing record is not an error. */
    void delete(String key) throws IOException;

    /**
     * Take the lock on {@code key} for {@code lease}: true if there was no
     * lock or it had expired (it is then taken over); false while an
     * unexpired lock exists, even one held by {@code owner}. A lock that is
     * not a valid lock object counts as expired one lease after it was last
     * written.
     */
    boolean tryClaim(String key, String owner, Duration lease) throws IOException;

    /** Remove the lock on {@code key} if {@code owner} still holds it (best effort). */
    void release(String key, String owner) throws IOException;
}
