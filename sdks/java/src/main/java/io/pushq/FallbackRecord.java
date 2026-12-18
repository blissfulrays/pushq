package io.pushq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;

/**
 * A stored task, format v1 (shared by every pushq SDK):
 * <pre>{@code
 * {"v":1,"base_url":"...","queue":"...","task_id":"...","request":{...},
 *  "saved_at":"RFC 3339","may_have_applied":bool,"attempts":int,"last_error":"..."}
 * }</pre>
 * {@code request} is the exact JSON body for {@code POST /v1/queues/{queue}/tasks}.
 * Unknown top-level fields are kept when the record is rewritten.
 */
final class FallbackRecord {

    static final int VERSION = 1;
    private static final int MAX_ERROR_LENGTH = 300;

    private final ObjectNode root;

    private FallbackRecord(ObjectNode root) {
        this.root = root;
    }

    /** First 32 hex chars of SHA-256 of {@code baseUrl + "\n" + queue + "\n" + taskId}. */
    static String key(String baseUrl, String queue, String taskId) {
        MessageDigest sha;
        try {
            sha = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        byte[] digest = sha.digest((baseUrl + "\n" + queue + "\n" + taskId).getBytes(StandardCharsets.UTF_8));
        StringBuilder sb = new StringBuilder(32);
        for (int i = 0; i < 16; i++) {
            sb.append(String.format("%02x", digest[i] & 0xFF));
        }
        return sb.toString();
    }

    static FallbackRecord create(String baseUrl, String queue, String taskId, ObjectNode request,
                                 Instant savedAt, boolean mayHaveApplied, int attempts, String lastError) {
        ObjectNode root = Json.MAPPER.createObjectNode();
        root.put("v", VERSION);
        root.put("base_url", baseUrl);
        root.put("queue", queue);
        root.put("task_id", taskId);
        root.set("request", request);
        root.put("saved_at", formatTime(savedAt));
        root.put("may_have_applied", mayHaveApplied);
        root.put("attempts", attempts);
        root.put("last_error", truncate(lastError));
        return new FallbackRecord(root);
    }

    /** Parses a stored record; throws {@link IOException} if it is malformed or not version 1. */
    static FallbackRecord parse(byte[] data) throws IOException {
        JsonNode node;
        try {
            node = Json.MAPPER.readTree(data);
        } catch (IOException e) {
            throw new IOException("not JSON", e);
        }
        if (node == null || !node.isObject()) {
            throw new IOException("not a JSON object");
        }
        JsonNode v = node.get("v");
        if (v == null || !v.canConvertToInt() || v.asInt() != VERSION) {
            throw new IOException("unsupported record version " + v);
        }
        for (String f : new String[]{"base_url", "queue", "task_id", "saved_at"}) {
            if (!node.path(f).isTextual()) {
                throw new IOException("missing or invalid " + f);
            }
        }
        if (!node.path("request").isObject()) {
            throw new IOException("missing or invalid request");
        }
        FallbackRecord r = new FallbackRecord((ObjectNode) node);
        try {
            r.savedAt();
            r.expiresAt();
        } catch (RuntimeException e) {
            throw new IOException("invalid timestamp: " + e.getMessage(), e);
        }
        return r;
    }

    byte[] toBytes() {
        try {
            return Json.MAPPER.writeValueAsBytes(root);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    ObjectNode json() {
        return root;
    }

    String baseUrl() {
        return root.get("base_url").asText();
    }

    String queue() {
        return root.get("queue").asText();
    }

    String taskId() {
        return root.get("task_id").asText();
    }

    ObjectNode request() {
        return (ObjectNode) root.get("request");
    }

    Instant savedAt() {
        return parseTime(root.get("saved_at").asText());
    }

    boolean mayHaveApplied() {
        return root.path("may_have_applied").asBoolean(false);
    }

    int attempts() {
        return root.path("attempts").asInt(0);
    }

    String lastError() {
        return root.path("last_error").asText(null);
    }

    /** {@code request.expires_at}, or null. */
    Instant expiresAt() {
        JsonNode e = request().get("expires_at");
        return e == null || e.isNull() ? null : parseTime(e.asText());
    }

    /** Records one more failed send. */
    void recordFailure(String lastError, boolean couldHaveReached) {
        root.put("attempts", attempts() + 1);
        root.put("last_error", truncate(lastError));
        root.put("may_have_applied", mayHaveApplied() || couldHaveReached);
    }

    DeferredTaskInfo info(String key) {
        return new DeferredTaskInfo(queue(), taskId(), savedAt(), attempts(), key);
    }

    /**
     * Rewrites relative timing as absolute so a late replay keeps the
     * caller's intent: {@code delay_seconds} becomes {@code schedule_time} and
     * {@code expire_after_seconds} becomes {@code expires_at}, both counted
     * from {@code firstAttempt}.
     */
    static void absolutize(ObjectNode request, Instant firstAttempt) {
        relativeToAbsolute(request, "delay_seconds", "schedule_time", firstAttempt);
        relativeToAbsolute(request, "expire_after_seconds", "expires_at", firstAttempt);
    }

    private static void relativeToAbsolute(ObjectNode request, String relative, String absolute, Instant base) {
        JsonNode rel = request.remove(relative);
        if (rel == null || rel.isNull()) {
            return;
        }
        long millis = Math.round(rel.asDouble() * 1000.0);
        request.put(absolute, formatTime(base.plusMillis(millis)));
    }

    /** RFC 3339 UTC with up to millisecond precision. */
    static String formatTime(Instant t) {
        return DateTimeFormatter.ISO_INSTANT.format(t.truncatedTo(ChronoUnit.MILLIS));
    }

    static Instant parseTime(String s) {
        return OffsetDateTime.parse(s).toInstant();
    }

    /** A short description of a pushq failure that never includes the request body. */
    static String describe(PushqException e) {
        if (e.getStatus() > 0) {
            String s = String.valueOf(e.getStatus());
            if (e.getCode() != null) {
                s += " " + e.getCode();
            }
            if (e.getDetail() != null && !e.getDetail().isEmpty()) {
                s += ": " + e.getDetail();
            }
            return truncate(s);
        }
        Throwable cause = e.getCause();
        if (cause == null) {
            return truncate(e.getMessage());
        }
        String msg = cause.getMessage();
        return truncate(cause.getClass().getSimpleName() + (msg == null ? "" : ": " + msg));
    }

    static String truncate(String s) {
        if (s == null) {
            return "";
        }
        return s.length() > MAX_ERROR_LENGTH ? s.substring(0, MAX_ERROR_LENGTH) : s;
    }
}
