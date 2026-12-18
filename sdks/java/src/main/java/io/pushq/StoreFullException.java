package io.pushq;

import java.io.IOException;

/**
 * Thrown by {@link FallbackStore#put} when a new record would exceed the
 * store's limits (record count or total size). Replacing an existing record
 * never throws it.
 */
public class StoreFullException extends IOException {

    private static final long serialVersionUID = 1L;

    public StoreFullException(String message) {
        super(message);
    }
}
