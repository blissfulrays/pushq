package io.pushq;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectoryStoreTest {

    @TempDir
    Path tmp;

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private boolean posix() {
        return tmp.getFileSystem().supportedFileAttributeViews().contains("posix");
    }

    @Test
    void putGetListDelete() throws IOException {
        DirectoryStore s = new DirectoryStore(tmp.resolve("store"));
        assertNull(s.get("k1"));
        assertEquals(Collections.emptyList(), s.list());
        s.put("k1", bytes("{\"a\":1}"));
        s.put("k2", bytes("{\"b\":2}"));
        assertArrayEquals(bytes("{\"a\":1}"), s.get("k1"));
        assertEquals(Arrays.asList("k1", "k2"), s.list());
        s.put("k1", bytes("{\"a\":3}"));
        assertArrayEquals(bytes("{\"a\":3}"), s.get("k1"));
        assertTrue(s.tryClaim("k1", "me", Duration.ofSeconds(60)));
        s.delete("k1");
        s.delete("k1"); // idempotent
        assertNull(s.get("k1"));
        assertFalse(Files.exists(s.getDirectory().resolve("k1.lock")), "delete removes the lock");
        assertEquals(Collections.singletonList("k2"), s.list());
    }

    @Test
    void createsPrivateDirectoryAndFiles() throws IOException {
        Path dir = tmp.resolve("a").resolve("b");
        DirectoryStore s = new DirectoryStore(dir);
        s.put("k1", bytes("{}"));
        if (posix()) {
            assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)));
            assertEquals("rw-------",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(dir.resolve("k1.json"))));
            s.tryClaim("k1", "me", Duration.ofSeconds(60));
            assertEquals("rw-------",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(dir.resolve("k1.lock"))));
        }
    }

    @Test
    void writesAreAtomicAndLeaveNoTempFiles() throws Exception {
        DirectoryStore s = new DirectoryStore(tmp);
        byte[] a = new byte[200_000];
        byte[] b = new byte[200_000];
        Arrays.fill(a, (byte) 'a');
        Arrays.fill(b, (byte) 'b');
        s.put("k", a);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> writer = pool.submit(() -> {
                for (int i = 0; i < 50; i++) {
                    s.put("k", i % 2 == 0 ? b : a);
                }
                return null;
            });
            while (!writer.isDone()) {
                byte[] got = s.get("k");
                assertTrue(Arrays.equals(got, a) || Arrays.equals(got, b), "never a partial record");
            }
            writer.get();
        } finally {
            pool.shutdown();
        }
        try (Stream<Path> files = Files.list(tmp)) {
            List<String> names = files.map(p -> p.getFileName().toString()).collect(Collectors.toList());
            assertEquals(Collections.singletonList("k.json"), names);
        }
    }

    @Test
    void tempFilesAreIgnoredAndStaleOnesCleaned() throws IOException {
        DirectoryStore s = new DirectoryStore(tmp);
        Path fresh = tmp.resolve(".k1.abcd.tmp");
        Path stale = tmp.resolve(".k2.ef01.tmp");
        Files.write(fresh, bytes("partial"));
        Files.write(stale, bytes("partial"));
        Files.setLastModifiedTime(stale, FileTime.from(Instant.now().minus(Duration.ofHours(2))));
        Files.write(tmp.resolve("notes.txt"), bytes("x"));
        s.put("k3", bytes("{}"));
        assertEquals(Collections.singletonList("k3"), s.list());
        assertTrue(Files.exists(fresh));
        assertFalse(Files.exists(stale), "temp files older than 1h are cleaned up");
    }

    @Test
    void limitsApplyToNewKeysOnly() throws IOException {
        DirectoryStore byCount = new DirectoryStore(tmp.resolve("count"), 2, 1_000_000);
        byCount.put("k1", bytes("{}"));
        byCount.put("k2", bytes("{}"));
        assertThrows(StoreFullException.class, () -> byCount.put("k3", bytes("{}")));
        byCount.put("k2", bytes("{\"replaced\":true}")); // replacing is always allowed
        byCount.delete("k1");
        byCount.put("k3", bytes("{}"));

        DirectoryStore bySize = new DirectoryStore(tmp.resolve("size"), 100, 10);
        bySize.put("k1", bytes("12345"));
        assertThrows(StoreFullException.class, () -> bySize.put("k2", bytes("123456")));
        bySize.put("k1", bytes("1234567890abc")); // replacing is always allowed
        bySize.put("k1", bytes("1"));
        bySize.put("k2", bytes("12345"));
    }

    @Test
    void locks() throws IOException {
        DirectoryStore s = new DirectoryStore(tmp);
        s.put("k", bytes("{}"));
        assertTrue(s.tryClaim("k", "owner-a", Duration.ofSeconds(60)));
        assertFalse(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)), "held by someone else");
        assertFalse(s.tryClaim("k", "owner-a", Duration.ofSeconds(60)), "held, even by the same owner");
        s.release("k", "owner-b"); // not the owner: no effect
        assertFalse(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)));
        s.release("k", "owner-a");
        assertTrue(s.tryClaim("k", "owner-b", Duration.ofSeconds(60)));

        // An expired lock is taken over.
        Files.write(tmp.resolve("k.lock"),
                new FallbackLock("owner-b", Instant.now().minusSeconds(1)).toJson());
        assertTrue(s.tryClaim("k", "owner-c", Duration.ofSeconds(60)));
        assertEquals("owner-c", FallbackLock.parse(Files.readAllBytes(tmp.resolve("k.lock"))).getOwner());

        // A lock being written (empty) is respected until a lease has passed.
        Files.write(tmp.resolve("k.lock"), new byte[0]);
        assertFalse(s.tryClaim("k", "owner-d", Duration.ofSeconds(60)));
        Files.setLastModifiedTime(tmp.resolve("k.lock"), FileTime.from(Instant.now().minusSeconds(120)));
        assertTrue(s.tryClaim("k", "owner-d", Duration.ofSeconds(60)));
    }

    @Test
    void rejectsKeysThatCouldEscapeTheDirectory() throws IOException {
        DirectoryStore s = new DirectoryStore(tmp);
        assertThrows(IllegalArgumentException.class, () -> s.put("../x", bytes("{}")));
        assertThrows(IllegalArgumentException.class, () -> s.get("a/b"));
        assertThrows(IllegalArgumentException.class, () -> s.put(".hidden", bytes("{}")));
    }
}
