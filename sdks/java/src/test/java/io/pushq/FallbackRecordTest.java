package io.pushq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/** Record format v1, against the shared cross-SDK fixtures. */
class FallbackRecordTest {

    static final Path FIXTURES = Paths.get("..", "testdata", "fallback");

    static byte[] fixture(String name) throws IOException {
        return Files.readAllBytes(FIXTURES.resolve(name));
    }

    @Test
    void parsesFixtureAndDerivesTheSameKey() throws IOException {
        FallbackRecord r = FallbackRecord.parse(fixture("record-v1.json"));
        assertEquals("https://api.pushqueue.dev", r.baseUrl());
        assertEquals("emails/welcome", r.queue());
        assertEquals("019b3a1e-6c2f-7d4a-9b1e-2f6a8c0d4e51", r.taskId());
        assertEquals(Instant.parse("2026-12-18T14:00:00Z"), r.savedAt());
        assertEquals(Instant.parse("2026-12-19T15:00:00Z"), r.expiresAt());
        assertTrue(r.mayHaveApplied());
        assertEquals(4, r.attempts());
        assertEquals("502 Bad Gateway", r.lastError());
        assertEquals("/hooks/send-welcome", r.request().get("path").asText());

        String expectedKey = new String(fixture("record-v1.key"), StandardCharsets.UTF_8).trim();
        assertEquals(expectedKey, FallbackRecord.key(r.baseUrl(), r.queue(), r.taskId()));
    }

    @Test
    void fixtureRoundTripsToAnEquivalentObject() throws IOException {
        JsonNode original = Json.MAPPER.readTree(fixture("record-v1.json"));
        FallbackRecord r = FallbackRecord.parse(fixture("record-v1.json"));
        assertEquals(original, Json.MAPPER.readTree(r.toBytes()));

        FallbackRecord rebuilt = FallbackRecord.create(r.baseUrl(), r.queue(), r.taskId(), r.request(),
                r.savedAt(), r.mayHaveApplied(), r.attempts(), r.lastError());
        assertEquals(original, Json.MAPPER.readTree(rebuilt.toBytes()));
    }

    @Test
    void unknownTopLevelFieldsAreIgnoredAndKept() throws IOException {
        ObjectNode node = (ObjectNode) Json.MAPPER.readTree(fixture("record-v1.json"));
        node.put("future_field", "x");
        FallbackRecord r = FallbackRecord.parse(Json.MAPPER.writeValueAsBytes(node));
        r.recordFailure("503 unavailable", true);
        JsonNode back = Json.MAPPER.readTree(r.toBytes());
        assertEquals("x", back.get("future_field").asText());
        assertEquals(5, back.get("attempts").asInt());
        assertEquals("503 unavailable", back.get("last_error").asText());
    }

    @Test
    void rejectsOtherVersionsAndMalformedRecords() throws IOException {
        ObjectNode node = (ObjectNode) Json.MAPPER.readTree(fixture("record-v1.json"));
        node.put("v", 2);
        assertThrows(IOException.class, () -> FallbackRecord.parse(Json.MAPPER.writeValueAsBytes(node)));
        node.remove("v");
        assertThrows(IOException.class, () -> FallbackRecord.parse(Json.MAPPER.writeValueAsBytes(node)));
        assertThrows(IOException.class, () -> FallbackRecord.parse("not json".getBytes(StandardCharsets.UTF_8)));
        assertThrows(IOException.class, () -> FallbackRecord.parse("[1]".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void parsesLockFixture() throws IOException {
        FallbackLock lock = FallbackLock.parse(fixture("lock-v1.json"));
        assertEquals("3f6c2a9e8b7d4c1a", lock.getOwner());
        assertEquals(Instant.parse("2026-12-18T14:01:00Z"), lock.getExpiresAt());
        assertEquals(Json.MAPPER.readTree(fixture("lock-v1.json")), Json.MAPPER.readTree(lock.toJson()));
    }

    @Test
    void relativeTimingBecomesAbsolute() {
        TaskCreate t = TaskCreate.builder().taskId("t1").path("/p").delaySeconds(90.5).expireAfterSeconds(3600)
                .build();
        ObjectNode req = Pushq.taskRequestBody(t, null);
        Instant first = Instant.parse("2026-12-18T10:00:00.123456Z");
        FallbackRecord.absolutize(req, first);
        assertFalse(req.has("delay_seconds"));
        assertFalse(req.has("expire_after_seconds"));
        assertEquals("2026-12-18T10:01:30.623Z", req.get("schedule_time").asText());
        assertEquals("2026-12-18T11:00:00.123Z", req.get("expires_at").asText());

        ObjectNode absolute = Pushq.taskRequestBody(TaskCreate.builder().path("/p")
                .scheduleTime(Instant.parse("2027-01-01T00:00:00Z")).build(), null);
        FallbackRecord.absolutize(absolute, first);
        assertEquals("2027-01-01T00:00:00Z", absolute.get("schedule_time").asText());
        assertNull(absolute.get("expires_at"));
    }

    @Test
    void lastErrorNeverIncludesTheBodyAndIsShort() {
        String detail = "x".repeat(2000);
        assertEquals(300, FallbackRecord.describe(new PushqException(503, "unavailable", detail)).length());
        assertEquals("503 unavailable: down", FallbackRecord.describe(new PushqException(503, "unavailable", "down")));
        String transport = FallbackRecord.describe(new PushqException("request to http://h/v1 failed: refused",
                new java.net.ConnectException("Connection refused")));
        assertEquals("ConnectException: Connection refused", transport);
    }

    @Test
    void timestampsAreRfc3339UtcWithMillis() {
        assertEquals("2026-12-18T10:00:00Z", FallbackRecord.formatTime(Instant.parse("2026-12-18T10:00:00Z")));
        assertEquals("2026-12-18T10:00:00.120Z",
                FallbackRecord.formatTime(Instant.parse("2026-12-18T10:00:00.120999Z")));
        assertEquals(Instant.parse("2026-12-18T08:00:00Z"), FallbackRecord.parseTime("2026-12-18T10:00:00+02:00"));
    }
}
