package io.pushq;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** A real pushq server ({@code PUSHQ_BIN}) plus a controllable proxy in front of it. */
final class PushqServer implements AutoCloseable {

    private static final HttpClient FORWARDER = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1).build();

    final Process process;
    final String url;

    private PushqServer(Process process, String url) {
        this.process = process;
        this.url = url;
    }

    static PushqServer start() throws Exception {
        int port = freePort();
        Process p = new ProcessBuilder(System.getenv("PUSHQ_BIN"), "dev", "--listen", "127.0.0.1:" + port, "--memory")
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        String url = "http://127.0.0.1:" + port;
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                HttpResponse<Void> r = FORWARDER.send(HttpRequest.newBuilder(URI.create(url + "/healthz")).build(),
                        HttpResponse.BodyHandlers.discarding());
                if (r.statusCode() == 200) {
                    break;
                }
            } catch (IOException notYet) {
                // not listening yet
            }
            if (System.currentTimeMillis() > deadline) {
                p.destroyForcibly();
                throw new IllegalStateException("pushq did not start");
            }
            Thread.sleep(100);
        }
        return new PushqServer(p, url);
    }

    @Override
    public void close() throws InterruptedException {
        process.destroy();
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
            process.destroyForcibly();
        }
    }

    static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /**
     * A proxy in front of the server. While {@link #down} is set it answers
     * every request 503 without forwarding. While {@link #loseCreates} is set
     * it forwards task creates but answers the client 502 (a lost response).
     */
    Proxy proxy() throws IOException {
        return new Proxy();
    }

    final class Proxy implements AutoCloseable {
        final AtomicBoolean down = new AtomicBoolean();
        final AtomicBoolean loseCreates = new AtomicBoolean();
        final AtomicInteger creates = new AtomicInteger();
        final HttpServer server;
        final String url;

        Proxy() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
            server.start();
            url = "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void handle(HttpExchange exchange) throws IOException {
            if (down.get()) {
                exchange.getRequestBody().readAllBytes();
                reply(exchange, 503, "application/problem+json",
                        "{\"status\":503,\"code\":\"unavailable\",\"detail\":\"down\"}".getBytes(StandardCharsets.UTF_8));
                return;
            }
            boolean isCreate = exchange.getRequestMethod().equals("POST")
                    && exchange.getRequestURI().getRawPath().endsWith("/tasks");
            if (isCreate) {
                creates.incrementAndGet();
            }
            HttpResponse<byte[]> real = forward(exchange);
            if (isCreate && loseCreates.get()) {
                reply(exchange, 502, "text/plain", "bad gateway".getBytes(StandardCharsets.UTF_8));
                return;
            }
            reply(exchange, real.statusCode(),
                    real.headers().firstValue("Content-Type").orElse("application/json"), real.body());
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    private HttpResponse<byte[]> forward(HttpExchange exchange) throws IOException {
        byte[] body = exchange.getRequestBody().readAllBytes();
        HttpRequest.Builder rb = HttpRequest.newBuilder(URI.create(url + exchange.getRequestURI()))
                .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
        for (String h : new String[]{"Content-Type", "Authorization", "Accept"}) {
            String v = exchange.getRequestHeaders().getFirst(h);
            if (v != null) {
                rb.header(h, v);
            }
        }
        try {
            return FORWARDER.send(rb.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    static void reply(HttpExchange exchange, int status, String contentType, byte[] body) throws IOException {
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
}
