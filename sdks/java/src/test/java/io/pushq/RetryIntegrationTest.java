package io.pushq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Retries end to end against a real pushq server. Runs only when
 * {@code PUSHQ_BIN} points at a built pushq binary.
 */
@EnabledIfEnvironmentVariable(named = "PUSHQ_BIN", matches = ".+")
class RetryIntegrationTest {

    private static final RetryPolicy FAST = RetryPolicy.builder()
            .initialDelay(Duration.ofMillis(10))
            .maxDelay(Duration.ofMillis(100))
            .maxElapsed(Duration.ofSeconds(10))
            .build();

    private static Process pushq;
    private static String pushqUrl;
    private static Pushq direct;
    private static final HttpClient forwarder = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1).build();

    @BeforeAll
    static void startPushq() throws Exception {
        int port = freePort();
        pushq = new ProcessBuilder(System.getenv("PUSHQ_BIN"), "dev", "--listen", "127.0.0.1:" + port, "--memory")
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        pushqUrl = "http://127.0.0.1:" + port;
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                HttpResponse<Void> r = forwarder.send(
                        HttpRequest.newBuilder(URI.create(pushqUrl + "/healthz")).build(),
                        HttpResponse.BodyHandlers.discarding());
                if (r.statusCode() == 200) {
                    break;
                }
            } catch (IOException notYet) {
                // not listening yet
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("pushq did not start");
            }
            Thread.sleep(100);
        }
        direct = Pushq.builder().baseUrl(pushqUrl).noRetry().build();
    }

    @AfterAll
    static void stopPushq() throws InterruptedException {
        if (pushq != null) {
            pushq.destroy();
            if (!pushq.waitFor(5, TimeUnit.SECONDS)) {
                pushq.destroyForcibly();
            }
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    void lostResponseOnCreateTaskYieldsExactlyOneTask() throws IOException {
        direct.createQueue("java-lost-response", null);

        AtomicBoolean dropped = new AtomicBoolean();
        AtomicInteger creates = new AtomicInteger();
        HttpServer proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        proxy.createContext("/", exchange -> {
            boolean isCreate = exchange.getRequestMethod().equals("POST")
                    && exchange.getRequestURI().getRawPath().endsWith("/tasks");
            if (isCreate) {
                creates.incrementAndGet();
            }
            HttpResponse<byte[]> real = forward(exchange);
            if (isCreate && dropped.compareAndSet(false, true)) {
                // pushq created the task, but the client never hears about it.
                reply(exchange, 502, "text/plain", "bad gateway".getBytes(StandardCharsets.UTF_8));
                return;
            }
            reply(exchange, real.statusCode(),
                    real.headers().firstValue("Content-Type").orElse("application/json"), real.body());
        });
        proxy.start();
        try {
            Pushq viaProxy = Pushq.builder()
                    .baseUrl("http://127.0.0.1:" + proxy.getAddress().getPort())
                    .retry(FAST)
                    .build();
            Task t = viaProxy.createTask("java-lost-response",
                    TaskCreate.builder().url("http://127.0.0.1:9/never").delaySeconds(3600).build());

            assertNotNull(t);
            assertTrue(dropped.get(), "the first response must have been dropped");
            assertEquals(2, creates.get(), "the create was retried once");
            List<Task> tasks = direct.listTasks("java-lost-response").getTasks();
            assertEquals(1, tasks.size(), "exactly one task, despite the retry");
            assertEquals(t.getId(), tasks.get(0).getId());
        } finally {
            proxy.stop(0);
        }
    }

    @Test
    void closedConnectionsThenSuccess() throws Exception {
        direct.createQueue("java-refused", null);
        int upstreamPort = URI.create(pushqUrl).getPort();

        AtomicInteger accepted = new AtomicInteger();
        ServerSocket listener = new ServerSocket(0);
        Thread acceptor = new Thread(() -> {
            while (!listener.isClosed()) {
                try {
                    Socket client = listener.accept();
                    if (accepted.incrementAndGet() <= 2) {
                        client.setSoLinger(true, 0); // reset, not a graceful close
                        client.close();
                        continue;
                    }
                    Socket upstream = new Socket("127.0.0.1", upstreamPort);
                    pump(client, upstream);
                    pump(upstream, client);
                } catch (IOException closed) {
                    return;
                }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
        try {
            Pushq viaProxy = Pushq.builder()
                    .baseUrl("http://127.0.0.1:" + listener.getLocalPort())
                    .retry(FAST)
                    .build();
            Task t = viaProxy.createTask("java-refused",
                    TaskCreate.builder().url("http://127.0.0.1:9/never").delaySeconds(3600).build());
            assertNotNull(t.getId());
            assertTrue(accepted.get() >= 3, "connections accepted: " + accepted.get());
            assertEquals(1, direct.listTasks("java-refused").getTasks().size());
        } finally {
            listener.close();
        }
    }

    @Test
    void refusedPortThenServerStarts() throws Exception {
        // Nothing listens on the port at first (connection refused), then a
        // forwarding proxy comes up there; purge (retried only on "never
        // sent" failures) still gets through.
        direct.createQueue("java-refused-purge", null);
        int port = freePort();
        HttpServer[] proxy = new HttpServer[1];
        Thread starter = new Thread(() -> {
            try {
                Thread.sleep(150);
                HttpServer p = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
                p.createContext("/", exchange -> {
                    HttpResponse<byte[]> real = forward(exchange);
                    reply(exchange, real.statusCode(),
                            real.headers().firstValue("Content-Type").orElse("application/json"), real.body());
                });
                p.start();
                proxy[0] = p;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        starter.start();
        try {
            Pushq viaPort = Pushq.builder().baseUrl("http://127.0.0.1:" + port).retry(FAST).build();
            Queue q = viaPort.purgeQueue("java-refused-purge");
            assertEquals("java-refused-purge", q.getName());
        } finally {
            starter.join();
            if (proxy[0] != null) {
                proxy[0].stop(0);
            }
        }
    }

    @Test
    void countQueuesAndTaskCountsAgainstTheServer() {
        direct.upsertQueue("java-count-a", null);
        direct.upsertQueue("java-count-b", null);
        direct.pauseQueue("java-count-b");
        direct.createTask("java-count-a",
                TaskCreate.builder().url("http://127.0.0.1:9/x").delaySeconds(3600).build());

        QueueCounts c = direct.countQueues("java-count-");
        assertEquals(2, c.getTotal());
        assertEquals(1, c.getRunning());
        assertEquals(1, c.getPaused());

        QueuePage paused = direct.listQueues(ListQueuesParams.builder()
                .namePrefix("java-count-").state("paused").build());
        assertEquals(1, paused.getQueues().size());
        assertEquals("java-count-b", paused.getQueues().get(0).getName());

        QueuePage counted = direct.listQueues(ListQueuesParams.builder()
                .namePrefix("java-count-a").taskCounts(true).build());
        assertEquals(1L, counted.getQueues().get(0).getTaskCount());
    }

    private static HttpResponse<byte[]> forward(HttpExchange exchange) throws IOException {
        byte[] body = exchange.getRequestBody().readAllBytes();
        HttpRequest.Builder rb = HttpRequest.newBuilder(URI.create(pushqUrl + exchange.getRequestURI()))
                .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
        for (String h : new String[]{"Content-Type", "Authorization", "Accept"}) {
            String v = exchange.getRequestHeaders().getFirst(h);
            if (v != null) {
                rb.header(h, v);
            }
        }
        try {
            return forwarder.send(rb.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private static void reply(HttpExchange exchange, int status, String contentType, byte[] body)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        if (body == null || body.length == 0) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        }
        exchange.close();
    }

    private static void pump(Socket from, Socket to) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[8192];
            try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                int n;
                while ((n = in.read(buf)) != -1) {
                    out.write(buf, 0, n);
                    out.flush();
                }
            } catch (IOException ignored) {
                // Either side closed.
            } finally {
                try {
                    from.close();
                    to.close();
                } catch (IOException ignored) {
                    // best effort
                }
            }
        });
        t.setDaemon(true);
        t.start();
    }
}
