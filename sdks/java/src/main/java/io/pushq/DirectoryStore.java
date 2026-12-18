package io.pushq;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A {@link FallbackStore} keeping one file per record in a local directory.
 *
 * <p>The directory is created with mode 0700 if missing, records are written
 * as {@code <key>.json} with mode 0600 (POSIX file systems only) through a
 * temporary file that is fsynced and atomically renamed into place, so a
 * reader never sees a partial record. Locks are {@code <key>.lock} files
 * created exclusively. Processes on the same machine (or sharing a network
 * file system with atomic rename and exclusive create) can share the
 * directory, including clients in other pushq SDKs.
 *
 * <p>Not suited to serverless functions or containers whose disk does not
 * outlive them: use {@code io.pushq.s3.S3Store} or your own store there.
 */
public final class DirectoryStore implements FallbackStore {

    /** Default record limit. */
    public static final int DEFAULT_MAX_RECORDS = 10_000;
    /** Default total size limit, 100 MiB. */
    public static final long DEFAULT_MAX_BYTES = 100L * 1024 * 1024;

    private static final Pattern KEY = Pattern.compile("^[A-Za-z0-9_-]{1,200}$");
    private static final Duration TEMP_MAX_AGE = Duration.ofHours(1);
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Path dir;
    private final int maxRecords;
    private final long maxBytes;
    private final boolean posix;

    /** A store in {@code dir} with the default limits (10,000 records, 100 MiB). */
    public DirectoryStore(Path dir) throws IOException {
        this(dir, DEFAULT_MAX_RECORDS, DEFAULT_MAX_BYTES);
    }

    /**
     * A store in {@code dir} holding at most {@code maxRecords} records of
     * {@code maxBytes} total; {@link #put} of a new record beyond either
     * throws {@link StoreFullException}.
     */
    public DirectoryStore(Path dir, int maxRecords, long maxBytes) throws IOException {
        this.dir = Objects.requireNonNull(dir, "dir").toAbsolutePath();
        if (maxRecords <= 0 || maxBytes <= 0) {
            throw new IllegalArgumentException("maxRecords and maxBytes must be positive");
        }
        this.maxRecords = maxRecords;
        this.maxBytes = maxBytes;
        this.posix = this.dir.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (!Files.isDirectory(this.dir)) {
            if (posix) {
                Files.createDirectories(this.dir,
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                Files.setPosixFilePermissions(this.dir, PosixFilePermissions.fromString("rwx------"));
            } else {
                Files.createDirectories(this.dir);
            }
        }
    }

    /** The directory records are kept in. */
    public Path getDirectory() {
        return dir;
    }

    @Override
    public void put(String key, byte[] data) throws IOException {
        Path target = recordPath(key);
        Objects.requireNonNull(data, "data");
        if (!Files.exists(target)) {
            long count = 0;
            long bytes = 0;
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, "*.json")) {
                for (Path p : ds) {
                    if (p.getFileName().toString().startsWith(".")) {
                        continue;
                    }
                    count++;
                    try {
                        bytes += Files.size(p);
                    } catch (NoSuchFileException gone) {
                        count--;
                    }
                }
            }
            if (count + 1 > maxRecords) {
                throw new StoreFullException("pushq: fallback store " + dir + " holds the maximum of "
                        + maxRecords + " records");
            }
            if (bytes + data.length > maxBytes) {
                throw new StoreFullException("pushq: fallback store " + dir + " would exceed "
                        + maxBytes + " bytes");
            }
        }
        writeAtomically(target, key, data);
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            return Files.readAllBytes(recordPath(key));
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    @Override
    public List<String> list() throws IOException {
        List<String> keys = new ArrayList<>();
        Instant tempCutoff = Instant.now().minus(TEMP_MAX_AGE);
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            for (Path p : ds) {
                String name = p.getFileName().toString();
                if (name.startsWith(".")) {
                    if (name.endsWith(".tmp")) {
                        cleanStaleTemp(p, tempCutoff);
                    }
                    continue;
                }
                if (name.endsWith(".json")) {
                    String key = name.substring(0, name.length() - ".json".length());
                    if (KEY.matcher(key).matches()) {
                        keys.add(key);
                    }
                }
            }
        }
        Collections.sort(keys);
        return keys;
    }

    @Override
    public void delete(String key) throws IOException {
        Files.deleteIfExists(recordPath(key));
        Files.deleteIfExists(lockPath(key));
    }

    @Override
    public boolean tryClaim(String key, String owner, Duration lease) throws IOException {
        Path lock = lockPath(key);
        byte[] json = FallbackLock.create(owner, lease).toJson();
        if (createNew(lock, json)) {
            return true;
        }
        if (!takeoverAllowed(lock, lease)) {
            return false;
        }
        Files.deleteIfExists(lock);
        // Losing this race to another claimer just means it sends the record.
        return createNew(lock, json);
    }

    @Override
    public void release(String key, String owner) throws IOException {
        Path lock = lockPath(key);
        byte[] data;
        try {
            data = Files.readAllBytes(lock);
        } catch (NoSuchFileException e) {
            return;
        }
        try {
            if (FallbackLock.parse(data).getOwner().equals(owner)) {
                Files.deleteIfExists(lock);
            }
        } catch (IOException unreadable) {
            // Not ours to remove.
        }
    }

    // ------------------------------------------------------------------ helpers

    private Path recordPath(String key) {
        return dir.resolve(checkKey(key) + ".json");
    }

    private Path lockPath(String key) {
        return dir.resolve(checkKey(key) + ".lock");
    }

    private static String checkKey(String key) {
        if (key == null || !KEY.matcher(key).matches()) {
            throw new IllegalArgumentException("pushq: invalid store key: " + key);
        }
        return key;
    }

    /** Whether an existing lock may be replaced: expired, or unreadable for a full lease. */
    private static boolean takeoverAllowed(Path lock, Duration lease) throws IOException {
        byte[] data;
        try {
            data = Files.readAllBytes(lock);
        } catch (NoSuchFileException gone) {
            return true;
        }
        try {
            FallbackLock existing = FallbackLock.parse(data);
            return existing.isExpired();
        } catch (IOException unreadable) {
            // Possibly being written right now; give it a full lease to appear.
            try {
                FileTime mtime = Files.getLastModifiedTime(lock);
                return mtime.toInstant().plus(lease).isBefore(Instant.now());
            } catch (NoSuchFileException gone) {
                return true;
            }
        }
    }

    private boolean createNew(Path path, byte[] data) throws IOException {
        try {
            write(path, data, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            return true;
        } catch (FileAlreadyExistsException e) {
            return false;
        }
    }

    private void writeAtomically(Path target, String key, byte[] data) throws IOException {
        byte[] rnd = new byte[8];
        RANDOM.nextBytes(rnd);
        StringBuilder suffix = new StringBuilder();
        for (byte b : rnd) {
            suffix.append(String.format("%02x", b & 0xFF));
        }
        Path tmp = dir.resolve("." + key + "." + suffix + ".tmp");
        try {
            write(tmp, data, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
        syncDirectory();
    }

    private void write(Path path, byte[] data, OpenOption... options) throws IOException {
        Set<OpenOption> opts = new HashSet<>(Arrays.asList(options));
        FileAttribute<?>[] attrs = posix
                ? new FileAttribute<?>[]{PosixFilePermissions.asFileAttribute(
                        EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE))}
                : new FileAttribute<?>[0];
        try (SeekableByteChannel ch = Files.newByteChannel(path, opts, attrs)) {
            ByteBuffer buf = ByteBuffer.wrap(data);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            if (ch instanceof FileChannel) {
                ((FileChannel) ch).force(true);
            }
        }
    }

    /** Makes the rename durable where the platform allows syncing a directory (best effort). */
    private void syncDirectory() {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException | RuntimeException notSupported) {
            // e.g. Windows cannot open a directory; the rename itself is still atomic.
        }
    }

    private static void cleanStaleTemp(Path p, Instant cutoff) {
        try {
            if (Files.getLastModifiedTime(p).toInstant().isBefore(cutoff)) {
                Files.deleteIfExists(p);
            }
        } catch (IOException ignored) {
            // Another process cleaned it, or it's busy: try again next time.
        }
    }
}
