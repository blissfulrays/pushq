package io.pushq.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.pushq.FallbackLock;
import io.pushq.StoreFullException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/** {@link S3Store} against an S3 emulator; runs when {@code PUSHQ_S3_ENDPOINT} is set. */
@EnabledIfEnvironmentVariable(named = "PUSHQ_S3_ENDPOINT", matches = ".+")
class S3StoreTest {

    private static S3Client s3;
    private static String bucket;

    @BeforeAll
    static void setUp() {
        s3 = S3TestSupport.client();
        bucket = S3TestSupport.newBucket(s3, "pushq-java-store");
    }

    @AfterAll
    static void tearDown() {
        s3.close();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static S3Store store(String prefix) {
        return S3Store.builder().client(s3).bucket(bucket).prefix(prefix).build();
    }

    @Test
    void putGetListDeleteWithPagination() throws IOException {
        S3Store s = store("crud");
        assertEquals("crud/", s.getPrefix());
        assertNull(s.get("k1"));
        assertEquals(Collections.emptyList(), s.list());
        s.put("k1", bytes("{\"a\":1}"));
        s.put("k1", bytes("{\"a\":2}"));
        assertArrayEquals(bytes("{\"a\":2}"), s.get("k1"));
        assertEquals("application/json", s3.headObject(b -> b.bucket(bucket).key("crud/pending/k1.json")).contentType());

        List<String> expected = new ArrayList<>();
        expected.add("k1");
        for (int i = 0; i < 1005; i++) { // > one ListObjectsV2 page
            String k = String.format("p%04d", i);
            s.put(k, bytes("{}"));
            expected.add(k);
        }
        List<String> listed = s.list();
        Collections.sort(listed);
        Collections.sort(expected);
        assertEquals(expected, listed);

        assertTrue(s.tryClaim("k1", "me", Duration.ofSeconds(60)));
        s.delete("k1");
        s.delete("k1"); // missing is fine
        assertNull(s.get("k1"));
        assertNull(getOrNull("crud/locks/k1.lock"), "delete removes the lock");
        assertFalse(s.list().contains("k1"));
    }

    @Test
    void locks() throws IOException {
        S3Store s = store("locks/");
        s.put("k", bytes("{}"));
        assertTrue(s.tryClaim("k", "owner-a", Duration.ofSeconds(60)));
        assertFalse(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)));
        assertFalse(s.tryClaim("k", "owner-a", Duration.ofSeconds(60)), "held, even by the same owner");
        s.release("k", "owner-b");
        assertFalse(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)));
        s.release("k", "owner-a");
        assertNull(getOrNull("locks/locks/k.lock"));
        assertTrue(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)));

        // Expired lock: taken over (If-Match on its ETag).
        s3.putObject(PutObjectRequest.builder().bucket(bucket).key("locks/locks/k.lock").build(),
                RequestBody.fromBytes(new FallbackLock("owner-b", Instant.now().minusSeconds(1)).toJson()));
        assertTrue(s.tryClaim("k", "owner-c", Duration.ofSeconds(60)));
        assertEquals("owner-c", FallbackLock.parse(getOrNull("locks/locks/k.lock")).getOwner());

        // Not a lock object, written just now: respected for a lease.
        s3.putObject(PutObjectRequest.builder().bucket(bucket).key("locks/locks/k.lock").build(),
                RequestBody.fromBytes(bytes("garbage")));
        assertFalse(s.tryClaim("k", "owner-d", Duration.ofSeconds(60)));
        assertTrue(s.tryClaim("k", "owner-d", Duration.ZERO.minusSeconds(5)), "older than the lease: expired");
    }

    @Test
    void maxRecordsAppliesToNewKeysOnly() throws IOException {
        S3Store s = S3Store.builder().client(s3).bucket(bucket).prefix("limited").maxRecords(2).build();
        s.put("a", bytes("{}"));
        s.put("b", bytes("{}"));
        assertThrows(StoreFullException.class, () -> s.put("c", bytes("{}")));
        s.put("b", bytes("{\"x\":1}"));
        s.delete("a");
        s.put("c", bytes("{}"));
        assertEquals(Arrays.asList("b", "c"), sorted(s.list()));
    }

    @Test
    void serverSideEncryptionHeaders() throws IOException {
        S3Store s = S3Store.builder().client(s3).bucket(bucket).prefix("sse").sse("AES256").build();
        s.put("k", bytes("{}"));
        HeadObjectResponse head = s3.headObject(b -> b.bucket(bucket).key("sse/pending/k.json"));
        assertEquals("AES256", head.serverSideEncryptionAsString());
        assertThrows(IllegalArgumentException.class,
                () -> S3Store.builder().client(s3).bucket(bucket).sse("rot13").build());
        assertThrows(IllegalArgumentException.class,
                () -> S3Store.builder().client(s3).bucket(bucket).kmsKeyId("k").build());
    }

    @Test
    void storeErrorsAreIOExceptions() {
        S3Store missing = S3Store.builder().client(s3).bucket("pushq-java-no-such-bucket").build();
        assertThrows(IOException.class, missing::list);
        assertThrows(IOException.class, () -> missing.put("k", bytes("{}")));
    }

    private static byte[] getOrNull(String key) {
        try {
            return s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(key).build()).asByteArray();
        } catch (software.amazon.awssdk.services.s3.model.NoSuchKeyException e) {
            return null;
        }
    }

    private static List<String> sorted(List<String> l) {
        List<String> c = new ArrayList<>(l);
        Collections.sort(c);
        return c;
    }
}
