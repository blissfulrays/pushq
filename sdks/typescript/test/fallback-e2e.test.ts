// Fallback store end to end: a real pushq server (PUSHQ_BIN) behind a proxy
// that fails on demand, with DirectoryStore and (when PUSHQ_S3_ENDPOINT is
// set) S3Store.
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { createServer as createTcpServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DirectoryStore } from "../src/directory-store.js";
import {
  decodeRecord, encodeRecord, Pushq, recordKey, type FallbackOptions, type FallbackStore,
} from "../src/index.js";
import { S3Store } from "../src/s3.js";
import { uuidv7 } from "../src/uuid.js";
import { newBucket, S3_ENDPOINT, s3Client } from "./s3-helpers.js";

const BIN = process.env.PUSHQ_BIN;
const fastRetry = { maxElapsedMs: 50, initialDelayMs: 5, maxDelayMs: 10 };

type Mode = "forward" | "down" | "lost";

describe.skipIf(!BIN)("fallback store end to end", () => {
  let proc: ChildProcess;
  let upstream: string;
  let proxy: Server;
  let proxyUrl: string;
  let mode: Mode = "forward";
  /** Task IDs pushq created through the proxy (201s). */
  const created: string[] = [];
  const tmpDirs: string[] = [];
  let direct: Pushq;

  beforeAll(async () => {
    const port = await freePort();
    upstream = `http://127.0.0.1:${port}`;
    direct = new Pushq({ baseUrl: upstream });
    proc = spawn(BIN!, ["dev", "--listen", `127.0.0.1:${port}`, "--memory"], { stdio: "ignore" });
    proxy = createServer(async (req, res) => {
      if (mode === "down") {
        await readBody(req);
        res.writeHead(503, { "Content-Type": "application/problem+json" })
          .end(JSON.stringify({ code: "unavailable", detail: "proxy says down" }));
        return;
      }
      const body = await readBody(req);
      const up = await fetch(upstream + req.url, {
        method: req.method,
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: body.length ? new Uint8Array(body) : undefined,
      });
      const text = await up.text();
      if (up.status === 201 && /\/tasks$/.test(req.url ?? "")) created.push(JSON.parse(text).id);
      if (mode === "lost" && req.method === "POST" && /\/tasks$/.test(req.url ?? "")) {
        res.writeHead(502, { "Content-Type": "application/problem+json" })
          .end(JSON.stringify({ code: "bad_gateway", detail: "response lost" }));
        return;
      }
      res.writeHead(up.status, { "Content-Type": up.headers.get("Content-Type") ?? "application/json" })
        .end(up.status === 204 ? undefined : text);
    });
    proxyUrl = `http://127.0.0.1:${await listen(proxy)}`;
    const deadline = Date.now() + 10_000;
    for (;;) {
      try {
        if ((await fetch(`${upstream}/healthz`)).ok) break;
      } catch {}
      if (Date.now() > deadline) throw new Error("pushq did not start");
      await sleep(100);
    }
  }, 20_000);

  afterAll(() => {
    proxy?.close();
    proc?.kill("SIGTERM");
    for (const d of tmpDirs) rmSync(d, { recursive: true, force: true });
  });

  const kinds: [string, () => Promise<FallbackStore>][] = [
    ["DirectoryStore", async () => {
      const d = mkdtempSync(join(tmpdir(), "pushq-e2e-"));
      tmpDirs.push(d);
      return new DirectoryStore(join(d, "pending"));
    }],
  ];
  if (S3_ENDPOINT) {
    kinds.push(["S3Store", async () => {
      const client = s3Client();
      return new S3Store({ bucket: await newBucket(client, "pushq-ts-e2e"), client });
    }]);
  }

  const clientFor = (store: FallbackStore, fb: Partial<FallbackOptions> = {}) =>
    new Pushq({ baseUrl: proxyUrl, retry: fastRetry, fallback: { store, autoFlush: false, ...fb } });

  async function queue(name: string) {
    await direct.upsertQueue(name, { target: { baseUrl: "http://127.0.0.1:9" } });
    return name;
  }
  const ids = async (q: string) => (await direct.listTasks(q, { pageSize: 1000 })).items.map((t) => t.id);

  describe.each(kinds)("%s", (kindName, makeStore) => {
    const kind = kindName.toLowerCase();
    it("outage: deferred, then delivered once pushq is back", async () => {
      const q = await queue(`fb-outage-${kind}`);
      const store = await makeStore();
      const pq = clientFor(store);
      mode = "down";
      const r = await pq.enqueue(q, { path: "/x", delaySeconds: 3600 });
      expect(r.status).toBe("deferred");
      expect(await store.list()).toEqual([recordKey(proxyUrl, q, r.taskId)]);
      expect(await pq.pendingCount()).toBe(1);
      mode = "forward";
      expect(await pq.flush()).toEqual({ delivered: 1, dropped: 0, remaining: 0, errors: 0 });
      expect(await store.list()).toEqual([]);
      expect(await ids(q)).toEqual([r.taskId]);
    });

    it("lost response: may_have_applied, then alreadyExisted on flush", async () => {
      const q = await queue(`fb-lost-${kind}`);
      const store = await makeStore();
      const delivered: boolean[] = [];
      const pq = clientFor(store, { onDelivered: (_, __, already) => delivered.push(already) });
      mode = "lost";
      const r = await pq.enqueue(q, { path: "/x", delaySeconds: 3600 });
      expect(r.status).toBe("deferred");
      const rec = decodeRecord((await store.get(recordKey(proxyUrl, q, r.taskId)))!);
      expect(rec.may_have_applied).toBe(true);
      mode = "forward";
      expect((await pq.flush()).delivered).toBe(1);
      expect(delivered).toEqual([true]);
      expect(await ids(q)).toEqual([r.taskId]);
      expect(await store.list()).toEqual([]);
    });

    it("two clients sharing a store flush concurrently: each task exactly once", async () => {
      const q = await queue(`fb-shared-${kind}`);
      const store = await makeStore();
      const a = clientFor(store);
      const b = clientFor(store);
      mode = "down";
      const want: string[] = [];
      for (let i = 0; i < 12; i++) want.push((await (i % 2 ? a : b).enqueue(q, { path: `/t${i}`, delaySeconds: 3600 })).taskId);
      expect(await store.list()).toHaveLength(12);
      mode = "forward";
      const before = created.length;
      const [ra, rb] = await Promise.all([a.flush(), b.flush()]);
      // A record the other client held during this pass is picked up by the next one.
      const rest = await a.flush();
      expect(ra.delivered + rb.delivered + rest.delivered).toBe(12);
      expect(await store.list()).toEqual([]);
      const createdNow = created.slice(before);
      expect(createdNow.sort()).toEqual([...want].sort()); // each created exactly once
      expect((await ids(q)).sort()).toEqual([...want].sort());
    });

    it("sends a record in the cross-language fixture format", async () => {
      const store = await makeStore();
      const fixture = decodeRecord(readFileSync(new URL("../../testdata/fallback/record-v1.json", import.meta.url)));
      const q = `${fixture.queue}-${kind}`;
      const id = uuidv7()!;
      const schedule = new Date(Math.ceil(Date.now() / 1000) * 1000 + 3600_000).toISOString();
      const expires = new Date(Date.parse(schedule) + 86400_000).toISOString();
      const rec = {
        ...fixture,
        base_url: proxyUrl,
        queue: q,
        task_id: id,
        saved_at: new Date().toISOString(),
        request: { ...fixture.request, task_id: id, schedule_time: schedule, expires_at: expires },
      };
      await store.put(recordKey(proxyUrl, q, id), encodeRecord(rec));
      mode = "forward";
      const pq = clientFor(store);
      expect((await pq.flush()).delivered).toBe(1);
      const queueCfg = await direct.getQueue(q); // created by create_queue
      expect(queueCfg.rateLimits.maxDispatchesPerSecond).toBe(10);
      expect(queueCfg.target.baseUrl).toBe("https://app.example.com");
      const task = await direct.getTask(q, id, { view: "full" });
      expect(task.method).toBe("POST");
      expect(task.headers?.["X-Source"]).toBe("signup");
      expect(JSON.parse(new TextDecoder().decode(task.body))).toEqual({ user_id: 42, plan: "pro" });
      expect(task.scheduleTime.toISOString()).toBe(schedule);
      expect(task.expiresAt?.toISOString()).toBe(expires);
      expect(task.retry?.maxAttempts).toBe(-1);
      expect(task.url).toContain("/hooks/send-welcome");
      expect(await store.list()).toEqual([]);
    });

    it("background flusher delivers after a deferral", async () => {
      const q = await queue(`fb-bg-${kind}`);
      const store = await makeStore();
      const pq = clientFor(store, { autoFlush: true, pollIntervalMs: 0 });
      mode = "down";
      const r = await pq.enqueue(q, { path: "/x", delaySeconds: 3600 });
      expect(r.status).toBe("deferred");
      mode = "forward";
      const deadline = Date.now() + 5000;
      while ((await store.list()).length > 0) {
        if (Date.now() > deadline) throw new Error("background flusher didn't deliver");
        await sleep(50);
      }
      await pq.close();
      expect(await ids(q)).toEqual([r.taskId]);
    }, 10_000);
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
