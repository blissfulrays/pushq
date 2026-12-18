package io.pushq;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Callable;

/**
 * Exercises the fallback without S3. Loaded by {@link OptionalAwsDependencyTest}
 * in a class loader that has no AWS SDK, to prove only {@code io.pushq.s3} needs it.
 */
public final class NoAwsProbe implements Callable<String> {

    @Override
    public String call() throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        Path dir = Files.createTempDirectory("pushq-noaws");
        try (Pushq c = Pushq.builder().baseUrl("http://127.0.0.1:" + port).noRetry()
                .fallback(Fallback.builder(new DirectoryStore(dir.resolve("store")))
                        .pollInterval(Duration.ZERO).build())
                .build()) {
            EnqueueResult r = c.enqueue("q", TaskCreate.builder().path("/p").build());
            FlushReport rep = c.flush();
            return r.getStatus() + " " + c.pendingCount() + " " + rep.getRemaining();
        }
    }
}
