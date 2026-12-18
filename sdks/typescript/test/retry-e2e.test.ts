// Retries against a real pushq server, through local proxies that lose a
// response or refuse connections. Gated on PUSHQ_BIN like integration.test.ts.
import { spawn, type ChildProcess } from "node:child_process";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { createConnection, createServer as createTcpServer, type Server as TcpServer } from "node:net";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pushq } from "../src/index.js";

const BIN = process.env.PUSHQ_BIN;
const PORT = 18235;
const UPSTREAM = `http://127.0.0.1:${PORT}`;
const fastRetry = { initialDelayMs: 20, maxDelayMs: 100 };

describe.skipIf(!BIN)("retries end to end", () => {
  let proc: ChildProcess;
  const closers: (() => void)[] = [];
  const direct = new Pushq({ baseUrl: UPSTREAM });

  beforeAll(async () => {
    proc = spawn(BIN!, ["dev", "--listen", `127.0.0.1:${PORT}`, "--memory"], { stdio: "ignore" });
    const deadline = Date.now() + 10_000;
    for (;;) {
      try {
        if ((await fetch(`${UPSTREAM}/healthz`)).ok) break;
      } catch {}
      if (Date.now() > deadline) throw new Error("pushq did not start");
      await sleep(100);
    }
  }, 20_000);

  afterAll(() => {
    for (const close of closers) close();
    proc?.kill("SIGTERM");
  });

  it("a lost createTask response is retried without creating a second task", async () => {
    await direct.upsertQueue("e2e-lost", { target: { baseUrl: "http://127.0.0.1:9" } });
    let dropped = 0;
    // Forwards everything to pushq, but swallows the response to the first
    // task creation and answers 502 instead.
    const proxy = createServer(async (req, res) => {
      const body = await readBody(req);
      const up = await fetch(UPSTREAM + req.url, {
        method: req.method,
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: body.length ? body : undefined,
      });
      const text = await up.text();
      if (dropped === 0 && req.method === "POST" && /\/tasks$/.test(req.url ?? "")) {
        dropped++;
        res.writeHead(502, { "Content-Type": "application/problem+json" })
          .end(JSON.stringify({ code: "unavailable", detail: "response lost" }));
        return;
      }
      res.writeHead(up.status, { "Content-Type": up.headers.get("Content-Type") ?? "application/json" })
        .end(up.status === 204 ? undefined : text);
    });
    const port = await listen(proxy);
    closers.push(() => proxy.close());

    const client = new Pushq({ baseUrl: `http://127.0.0.1:${port}`, retry: fastRetry });
    const task = await client.createTask("e2e-lost", { path: "/x", delaySeconds: 3600 });
    expect(dropped).toBe(1);
    expect(task.id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    const page = await direct.listTasks("e2e-lost");
    expect(page.items.map((t) => t.id)).toEqual([task.id]);
  });

  it("connection refused, then success", async () => {
    await direct.upsertQueue("e2e-refused", { target: { baseUrl: "http://127.0.0.1:9" } });
    for (const call of ["createTask", "purgeQueue"] as const) {
      const port = await freePort();
      let calls = 0;
      let forwarder: TcpServer | undefined;
      // Nothing listens on `port` for the first two attempts (ECONNREFUSED);
      // before the third, a TCP forwarder to pushq starts there.
      const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
        if (++calls === 3) {
          forwarder = createTcpServer((sock) => {
            const up = createConnection(PORT, "127.0.0.1");
            sock.pipe(up).pipe(sock);
            sock.on("error", () => up.destroy());
            up.on("error", () => sock.destroy());
          });
          await new Promise<void>((resolve) => forwarder!.listen(port, "127.0.0.1", resolve));
          closers.push(() => forwarder!.close());
        }
        return fetch(input, init);
      }) as typeof fetch;
      const client = new Pushq({ baseUrl: `http://127.0.0.1:${port}`, retry: fastRetry, fetch: fetchFn });
      if (call === "createTask") {
        const task = await client.createTask("e2e-refused", { path: "/x", delaySeconds: 3600 });
        expect((await direct.getTask("e2e-refused", task.id)).id).toBe(task.id);
      } else {
        expect((await client.purgeQueue("e2e-refused")).name).toBe("e2e-refused");
      }
      expect(calls).toBe(3);
      forwarder?.close();
    }
  });
});

function readBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function listen(server: Server): Promise<number> {
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve((server.address() as { port: number }).port)));
}

/** A port nothing listens on (connections to it are refused). */
async function freePort(): Promise<number> {
  const s = createTcpServer();
  await new Promise<void>((resolve) => s.listen(0, "127.0.0.1", resolve));
  const port = (s.address() as { port: number }).port;
  await new Promise<void>((resolve) => s.close(() => resolve()));
  return port;
}

function sleep(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}
