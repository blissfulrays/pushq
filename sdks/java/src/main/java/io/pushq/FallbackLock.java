package io.pushq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * The lock object {@link FallbackStore} implementations keep next to a record
 * while a client sends it: {@code {"owner":"<16 hex>","expires_at":"RFC 3339"}}.
 * Public so custom stores can share the format with the built-in ones.
 */
public final class FallbackLock {

    private final String owner;
    private final Instant expiresAt;

    public FallbackLock(String owner, Instant expiresAt) {
        this.owner = Objects.requireNonNull(owner, "owner");
        this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
    }

    /** A lock for {@code owner} that expires {@code lease} from now. */
    public static FallbackLock create(String owner, Duration lease) {
        return new FallbackLock(owner, Instant.now().plus(lease));
    }

    /** Parses a lock object; throws {@link IOException} if it is not one. */
    public static FallbackLock parse(byte[] data) throws IOException {
        JsonNode node = Json.MAPPER.readTree(data);
        if (node == null || !node.isObject() || !node.path("owner").isTextual()
                || !node.path("expires_at").isTextual()) {
            throw new IOException("pushq: not a fallback lock object");
        }
        try {
            return new FallbackLock(node.get("owner").asText(),
                    FallbackRecord.parseTime(node.get("expires_at").asText()));
        } catch (RuntimeException e) {
            throw new IOException("pushq: invalid fallback lock expires_at", e);
        }
    }

    public String getOwner() {
        return owner;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    /** Whether the lease has run out. */
    public boolean isExpired() {
        return !Instant.now().isBefore(expiresAt);
    }

    /** The lock as UTF-8 JSON. */
    public byte[] toJson() {
        ObjectNode node = Json.MAPPER.createObjectNode();
        node.put("owner", owner);
        node.put("expires_at", FallbackRecord.formatTime(expiresAt));
        try {
            return Json.MAPPER.writeValueAsBytes(node);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
