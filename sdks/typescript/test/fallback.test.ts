// enqueue / enqueueTasks / flush with a scripted fetch and an in-memory store.
import { describe, expect, it } from "vitest";
import {
  Pushq, PushqError, recordKey, type FallbackOptions, type FallbackRecordInfo, type PushqOptions,
} from "../src/index.js";
import { encodeLock } from "../src/store.js";
import { MemoryStore } from "./memory-store.js";

const BASE = "http://pushq.test";
const UUIDV7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const taskJson = (id: string, queue = "q") => ({
  id, queue, state: "pending", url: "/x", method: "POST",
  schedule_time: "2026-01-02T03:04:05Z", created_at: "2026-01-02T03:04:05Z",
  dispatch_deadline_seconds: 600, dispatch_count: 0, response_count: 0,
});

interface Call { method: string; url: string; path: string; body: any }
type Reply = { status: number; body?: unknown } | Error | "hang";
const problem = (status: number, code: string): Reply => ({ status, body: { code, detail: code } });
const refused = () => new TypeError("fetch failed", { cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" }) });
const reset = () => new TypeError("fetch failed", { cause: Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }) });

/** pushq stand-in: `up` answers like pushq (tasks created by id), otherwise `down` answers every call. */
function fakeServer() {
  const calls: Call[] = [];
  const tasks = new Map<string, unknown>();
  const state = { down: undefined as undefined | (() => Reply), override: undefined as undefined | ((c: Call) => Reply | undefined) };
  const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const call: Call = {
      method: init?.method ?? "GET", url, path: url.slice(BASE.length),
      body: init?.body === undefined ? undefined : JSON.parse(String(init.body)),
    };
    calls.push(call);
    let reply: Reply | undefined = state.override?.(call);
    if (!reply && state.down) reply = state.down();
    if (!reply) reply = answer(call);
    if (reply === "hang") {
      return new Promise<Response>((_, reject) => {
        const sig = init?.signal;
        sig?.addEventListener("abort", () => reject(sig.reason), { once: true });
      });
    }
    if (reply instanceof Error) throw reply;
    return new Response(reply.body === undefined ? null : JSON.stringify(reply.body), {
      status: reply.status, headers: { "Content-Type": "application/json" },
    });
  }) as typeof fetch;

  function answer(c: Call): Reply {
    let m = /^\/v1\/queues\/([^/]+)\/tasks$/.exec(c.path);
    if (m && c.method === "POST") {
      const id = c.body.task_id;
      if (tasks.has(id)) return problem(409, "already_exists");
      const t = taskJson(id, decodeURIComponent(m[1]));
      tasks.set(id, t);
      return { status: 201, body: t };
    }
    m = /^\/v1\/queues\/([^/]+)\/tasks:batch$/.exec(c.path);
    if (m && c.method === "POST") {
      return {
        status: 200,
        body: {
          results: c.body.tasks.map((it: any, index: number) => {
            const t = taskJson(it.task_id, decodeURIComponent(m![1]));
            tasks.set(it.task_id, t);
            return { index, task: t };
          }),
        },
      };
    }
    m = /^\/v1\/queues\/([^/]+)\/tasks\/([^/?]+)/.exec(c.path);
    if (m && c.method === "GET") {
      const t = tasks.get(decodeURIComponent(m[2]));
      return t ? { status: 200, body: t } : problem(404, "not_found");
    }
    return problem(404, "not_found");
  }

  const posts = () => calls.filter((c) => c.method === "POST");
  return { calls, tasks, state, fetchFn, posts };
}

function setup(opts: { fallback?: Partial<FallbackOptions> | false; client?: Partial<PushqOptions> } = {}) {
  const server = fakeServer();
  const store = new MemoryStore();
  const events: { kind: string; info?: FallbackRecordInfo; arg?: unknown; arg2?: unknown }[] = [];
  const fallback: FallbackOptions | undefined = opts.fallback === false ? undefined : {
    store,
    autoFlush: false,
    onDeferred: (info, err) => events.push({ kind: "deferred", info, arg: err }),
    onDelivered: (info, task, already) => events.push({ kind: "delivered", info, arg: task, arg2: already }),
    onDropped: (info, reason, err) => events.push({ kind: "dropped", info, arg: reason, arg2: err }),
    onError: (err) => events.push({ kind: "error", arg: err }),
    ...opts.fallback,
  };
  const pq = new Pushq({
    baseUrl: BASE + "/", apiKey: "pq_secret_key", fetch: server.fetchFn,
    retry: { maxElapsedMs: 40, initialDelayMs: 1, maxDelayMs: 4 }, fallback, ...opts.client,
  });
  return { pq, server, store, events };
}

const only = (store: MemoryStore) => {
  const keys = [...store.records.keys()];
  expect(keys).toHaveLength(1);
  return { key: keys[0], rec: store.json(keys[0]) };
};

describe("enqueue", () => {
  it("creates the task when pushq is up", async () => {
    const { pq, store, server } = setup();
    const r = await pq.enqueue("q", { path: "/x" });
    expect(r.status).toBe("created");
    expect(r.taskId).toMatch(UUIDV7);
    if (r.status === "created") expect(r.task.id).toBe(r.taskId);
    expect(r.error).toBeNull();
    expect(store.records.size).toBe(0);
    expect(server.posts()[0].body.task_id).toBe(r.taskId);
  });

  it("defers on 503 after retries, saving a v1 record", async () => {
    const { pq, store, server, events } = setup();
    server.state.down = () => problem(503, "unavailable");
    const before = Date.now();
    const r = await pq.enqueue("emails/welcome", {
      path: "/x", jsonBody: { a: 1 }, delaySeconds: 60, expireAfterSeconds: 3600, createQueue: {},
    });
    expect(r.status).toBe("deferred");
    expect(r.task).toBeNull();
    expect(r.error).toBeInstanceOf(PushqError);
    expect(server.posts().length).toBeGreaterThan(1);
    const { key, rec } = only(store);
    expect(key).toBe(recordKey(BASE, "emails/welcome", r.taskId));
    expect(rec).toMatchObject({
      v: 1, base_url: BASE, queue: "emails/welcome", task_id: r.taskId,
      may_have_applied: true, last_error: "503 unavailable", attempts: server.posts().length,
    });
    expect(rec.request).toMatchObject({ task_id: r.taskId, path: "/x", json_body: { a: 1 }, create_queue: {} });
    expect(rec.request.delay_seconds).toBeUndefined();
    expect(rec.request.expire_after_seconds).toBeUndefined();
    const sched = Date.parse(rec.request.schedule_time);
    expect(sched).toBeGreaterThanOrEqual(before + 60_000);
    expect(sched).toBeLessThan(Date.now() + 60_000);
    expect(Date.parse(rec.request.expires_at) - sched).toBe(3540_000);
    expect(Date.parse(rec.saved_at)).toBeGreaterThanOrEqual(before);
    expect(new TextDecoder().decode(store.records.get(key))).not.toContain("pq_secret_key");
    expect(events.map((e) => e.kind)).toEqual(["deferred"]);
    expect(events[0].info).toMatchObject({ queue: "emails/welcome", taskId: r.taskId, key });
    expect(await pq.pendingCount()).toBe(1);
  });

  it.each([
    ["connection refused", () => refused() as Reply, false],
    ["connection reset", () => reset() as Reply, true],
    ["429", () => problem(429, "resource_exhausted"), false],
    ["500", () => problem(500, "internal"), true],
    ["502", () => problem(502, "bad_gateway"), true],
    ["504", () => problem(504, "timeout"), true],
  ])("defers on %s (may_have_applied %s)", async (_, reply, applied) => {
    const { pq, store, server } = setup();
    server.state.down = reply;
    const r = await pq.enqueue("q", { path: "/x" });
    expect(r.status).toBe("deferred");
    expect(only(store).rec.may_have_applied).toBe(applied);
  });

  it("refused then 503: may_have_applied", async () => {
    const { pq, store, server } = setup();
    let n = 0;
    server.state.down = () => (n++ === 0 ? problem(503, "unavailable") : refused());
    expect((await pq.enqueue("q", { path: "/x" })).status).toBe("deferred");
    expect(only(store).rec.may_have_applied).toBe(true);
  });

  it("defers on a per-attempt timeout", async () => {
    const { pq, store, server } = setup({ client: { timeoutMs: 20, retry: false } });
    server.state.down = () => "hang";
    const r = await pq.enqueue("q", { path: "/x" });
    expect(r.status).toBe("deferred");
    expect(only(store).rec).toMatchObject({ may_have_applied: true, attempts: 1 });
  });

  it.each([
    ["400", problem(400, "invalid_argument")],
    ["401", problem(401, "unauthenticated")],
    ["403", problem(403, "permission_denied")],
    ["404", problem(404, "not_found")],
    ["409 on the first attempt", problem(409, "already_exists")],
  ])("does not defer on %s", async (_, reply) => {
    const { pq, store, server, events } = setup();
    server.state.down = () => reply;
    await expect(pq.enqueue("q", { path: "/x" })).rejects.toBeInstanceOf(PushqError);
    expect(server.posts()).toHaveLength(1);
    expect(store.records.size).toBe(0);
    expect(events).toEqual([]);
  });

  it("does not defer client-side validation errors", async () => {
    const { pq, store, server } = setup();
    await expect(pq.enqueue("q", { path: "/x", url: "https://e.com" })).rejects.toThrow(/url or path/);
    expect(server.calls).toHaveLength(0);
    expect(store.records.size).toBe(0);
  });

  it("does not defer a cancelled call", async () => {
    const { pq, store, server } = setup();
    server.state.down = () => "hang";
    const ctrl = new AbortController();
    const reason = new Error("stop");
    setTimeout(() => ctrl.abort(reason), 10);
    await expect(pq.enqueue("q", { path: "/x" }, { signal: ctrl.signal })).rejects.toBe(reason);
    expect(store.records.size).toBe(0);
  });

  it("does not defer when cancelled during the retry wait", async () => {
    const { pq, store, server } = setup({ client: { retry: { initialDelayMs: 1000, maxDelayMs: 1000 } } });
    server.state.down = () => problem(503, "unavailable");
    const ctrl = new AbortController();
    setTimeout(() => ctrl.abort(), 10);
    await expect(pq.enqueue("q", { path: "/x" }, { signal: ctrl.signal })).rejects.toThrow();
    expect(store.records.size).toBe(0);
  });

  it("a store failure rethrows the pushq error with the store error as cause, and reports it", async () => {
    const { pq, store, server, events } = setup();
    server.state.down = () => problem(503, "unavailable");
    const storeErr = new Error("disk full");
    store.failPut = storeErr;
    const err = await pq.enqueue("q", { path: "/x" }).catch((e) => e);
    expect(err).toBeInstanceOf(PushqError);
    expect(err.status).toBe(503);
    expect(err.cause).toBe(storeErr);
    expect(events).toEqual([{ kind: "error", arg: storeErr }]);
  });

  it("without a store behaves like createTask", async () => {
    const { pq, server } = setup({ fallback: false });
    expect((await pq.enqueue("q", { path: "/x" })).status).toBe("created");
    server.state.down = () => problem(503, "unavailable");
    await expect(pq.enqueue("q", { path: "/x" })).rejects.toMatchObject({ status: 503 });
    expect(await pq.pendingCount()).toBe(0);
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 0, errors: 0 });
  });

  it("always generates a task_id, even with retries off", async () => {
    for (const client of [{ retry: false as const }, {}]) {
      const { pq, server } = setup({ client, fallback: false });
      await pq.enqueue("q", { path: "/x" }, { retry: false });
      expect(server.posts()[0].body.task_id).toMatch(UUIDV7);
    }
    const { pq, server } = setup({ client: { retry: false } });
    server.state.down = () => problem(503, "unavailable");
    const r = await pq.enqueue("q", { path: "/x", taskId: "mine" });
    expect(r).toMatchObject({ status: "deferred", taskId: "mine" });
  });

  it("callbacks that throw are ignored", async () => {
    const { pq, server } = setup({
      fallback: { onDeferred: () => { throw new Error("boom"); } },
    });
    server.state.down = () => problem(503, "unavailable");
    expect((await pq.enqueue("q", { path: "/x" })).status).toBe("deferred");
  });
});

describe("enqueueTasks", () => {
  it("creates all when pushq is up", async () => {
    const { pq, store } = setup();
    const res = await pq.enqueueTasks("q", [{ path: "/a" }, { path: "/b" }]);
    expect(res.map((r) => r.status)).toEqual(["created", "created"]);
    expect(store.records.size).toBe(0);
  });

  it("saves every item when the whole request fails, with create_queue", async () => {
    const { pq, store, server, events } = setup();
    server.state.down = () => problem(502, "bad_gateway");
    const res = await pq.enqueueTasks("q", [{ path: "/a" }, { path: "/b", taskId: "b1" }], {
      createQueue: { rateLimits: { maxDispatchesPerSecond: 5 } },
    });
    expect(res.map((r) => [r.index, r.status])).toEqual([[0, "deferred"], [1, "deferred"]]);
    expect(res[1].taskId).toBe("b1");
    expect(store.records.size).toBe(2);
    for (const r of res) {
      const rec = store.json(recordKey(BASE, "q", r.taskId));
      expect(rec.request.create_queue).toEqual({ rate_limits: { max_dispatches_per_second: 5 } });
      expect(rec.may_have_applied).toBe(true);
    }
    expect(events.filter((e) => e.kind === "deferred")).toHaveLength(2);
  });

  it("all or nothing when the store fails", async () => {
    const { pq, store, server } = setup();
    server.state.down = () => problem(503, "unavailable");
    let n = 0;
    const put = store.put.bind(store);
    store.put = async (k, d) => {
      if (n++ === 1) throw new Error("full");
      return put(k, d);
    };
    await expect(pq.enqueueTasks("q", [{ path: "/a" }, { path: "/b" }])).rejects.toMatchObject({ status: 503 });
    expect(store.records.size).toBe(0);
  });

  it("saves items with an internal error, returns other item errors", async () => {
    const { pq, store, server } = setup();
    server.state.override = (c) => c.path.endsWith(":batch") ? {
      status: 200,
      body: {
        results: [
          { index: 0, task: taskJson(c.body.tasks[0].task_id) },
          { index: 1, error: { code: "internal", detail: "db hiccup" } },
          { index: 2, error: { code: "invalid_argument", detail: "bad path" } },
        ],
      },
    } : undefined;
    const res = await pq.enqueueTasks("q", [{ path: "/a" }, { path: "/b" }, { path: "c" }]);
    expect(res.map((r) => r.status)).toEqual(["created", "deferred", "error"]);
    expect(res[2].error).toEqual({ code: "invalid_argument", detail: "bad path" });
    const { rec } = only(store);
    expect(rec.task_id).toBe(res[1].taskId);
    expect(rec.request.path).toBe("/b");
  });

  it("rejects createQueue on items", async () => {
    const { pq } = setup();
    await expect(pq.enqueueTasks("q", [{ path: "/a", createQueue: {} }])).rejects.toThrow(/options/);
  });
});

describe("flush", () => {
  async function deferred(n: number, reply: () => Reply = () => problem(503, "unavailable"), o = {}) {
    const ctx = setup(o);
    ctx.server.state.down = reply;
    const ids: string[] = [];
    for (let i = 0; i < n; i++) ids.push((await ctx.pq.enqueue("q", { path: `/t${i}` })).taskId);
    ctx.server.state.down = undefined;
    ctx.server.calls.length = 0;
    ctx.events.length = 0;
    return { ...ctx, ids };
  }

  it("delivers saved tasks and empties the store", async () => {
    const { pq, store, server, events, ids } = await deferred(3);
    expect(await pq.flush()).toEqual({ delivered: 3, dropped: 0, remaining: 0, errors: 0 });
    expect(store.records.size).toBe(0);
    expect(store.locks.size).toBe(0);
    expect(server.posts().map((c) => c.body.task_id).sort()).toEqual([...ids].sort());
    expect(events.map((e) => [e.kind, e.arg2])).toEqual([["delivered", false], ["delivered", false], ["delivered", false]]);
  });

  it("skips a record claimed by someone else", async () => {
    const { pq, store, server } = await deferred(1);
    const key = [...store.records.keys()][0];
    store.locks.set(key, encodeLock("other", 60_000));
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 1, errors: 0 });
    expect(server.calls).toHaveLength(0);
    store.locks.set(key, encodeLock("other", -1)); // expired lock: taken over
    expect((await pq.flush()).delivered).toBe(1);
  });

  it("skips invalid records and v != 1, reporting onError", async () => {
    const { pq, store, events } = setup();
    store.records.set("a".repeat(32), new TextEncoder().encode("{not json"));
    store.setJson("b".repeat(32), { v: 2, base_url: BASE });
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 2, errors: 2 });
    expect(store.records.size).toBe(2);
    expect(store.locks.size).toBe(0);
    expect(events.map((e) => e.kind)).toEqual(["error", "error"]);
  });

  it("skips another server's records", async () => {
    const { store, events } = await deferred(1);
    const { pq, server } = setup({ client: { baseUrl: "http://other.test" }, fallback: { store } });
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 1, errors: 0 });
    expect(server.calls).toHaveLength(0);
    expect(events).toEqual([]);
    expect(store.locks.size).toBe(0);
  });

  it("drops expired records without sending", async () => {
    const { pq, store, server, events } = await deferred(1);
    const key = [...store.records.keys()][0];
    store.setJson(key, { ...store.json(key), request: { ...store.json(key).request, expires_at: "2020-01-01T00:00:00Z" } });
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 1, remaining: 0, errors: 0 });
    expect(server.calls).toHaveLength(0);
    expect(events.map((e) => [e.kind, e.arg])).toEqual([["dropped", "expired"]]);
  });

  it("drops records older than maxAge", async () => {
    const { pq, store, server, events } = await deferred(1, undefined, { fallback: { maxAgeMs: 1000 } });
    const key = [...store.records.keys()][0];
    store.setJson(key, { ...store.json(key), saved_at: new Date(Date.now() - 2000).toISOString() });
    expect((await pq.flush()).dropped).toBe(1);
    expect(server.calls).toHaveLength(0);
    expect(events.map((e) => [e.kind, e.arg])).toEqual([["dropped", "max_age"]]);
  });

  it("dedup guard: a task that already exists is not resent", async () => {
    const { pq, store, server, events, ids } = await deferred(1, undefined, { fallback: { dedupCheckAfterMs: 0 } });
    server.tasks.set(ids[0], taskJson(ids[0]));
    await new Promise((r) => setTimeout(r, 2));
    expect((await pq.flush()).delivered).toBe(1);
    expect(server.calls.map((c) => c.method)).toEqual(["GET"]);
    expect(events.map((e) => [e.kind, e.arg2])).toEqual([["delivered", true]]);
    expect((events[0].arg as any).id).toBe(ids[0]);
    expect(store.records.size).toBe(0);
  });

  it("dedup guard: 404 sends it", async () => {
    const { pq, server, events } = await deferred(1, undefined, { fallback: { dedupCheckAfterMs: 0 } });
    await new Promise((r) => setTimeout(r, 2));
    expect((await pq.flush()).delivered).toBe(1);
    expect(server.calls.map((c) => c.method)).toEqual(["GET", "POST"]);
    expect(events[0].arg2).toBe(false);
  });

  it("dedup guard: not used when the task can't have been created", async () => {
    const { pq, server } = await deferred(1, () => refused(), { fallback: { dedupCheckAfterMs: 0 } });
    await new Promise((r) => setTimeout(r, 2));
    await pq.flush();
    expect(server.calls.map((c) => c.method)).toEqual(["POST"]);
  });

  it("dedup guard: a failing GET counts as a send failure", async () => {
    const { pq, store, server } = await deferred(2, undefined, { fallback: { dedupCheckAfterMs: 0 } });
    server.state.down = () => problem(503, "unavailable");
    await new Promise((r) => setTimeout(r, 2));
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 2, errors: 0 });
    expect(server.calls.map((c) => c.method)).toEqual(["GET"]);
    expect(store.records.size).toBe(2);
  });

  it("409 already_exists: fetches the task and reports alreadyExisted", async () => {
    const { pq, store, server, events, ids } = await deferred(1);
    server.tasks.set(ids[0], taskJson(ids[0]));
    expect((await pq.flush()).delivered).toBe(1);
    expect(server.calls.map((c) => c.method)).toEqual(["POST", "GET"]);
    expect(events[0].arg2).toBe(true);
    expect((events[0].arg as any).id).toBe(ids[0]);
    expect(store.records.size).toBe(0);
  });

  it("a deferrable failure updates the record and stops the pass, sending once", async () => {
    const { pq, store, server, events } = await deferred(3, () => refused());
    const before = new Map([...store.records.keys()].map((k) => [k, store.json(k).attempts]));
    server.state.down = () => problem(502, "bad_gateway");
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 3, errors: 0 });
    expect(server.calls).toHaveLength(1); // one attempt, no retry loop
    const sent = recordKey(BASE, "q", server.calls[0].body.task_id);
    const rec = store.json(sent);
    expect(rec.attempts).toBe(before.get(sent)! + 1);
    expect(rec.last_error).toBe("502 bad_gateway");
    expect(rec.may_have_applied).toBe(true); // was false (refused); 502 could have reached
    expect(store.locks.size).toBe(0);
    expect(events).toEqual([]);
  });

  it("401/403 keeps the record, reports onError and stops", async () => {
    for (const status of [401, 403]) {
      const { pq, store, server, events } = await deferred(2);
      server.state.down = () => problem(status, "unauthenticated");
      expect(await pq.flush()).toEqual({ delivered: 0, dropped: 0, remaining: 2, errors: 1 });
      expect(server.calls).toHaveLength(1);
      expect(store.records.size).toBe(2);
      expect(store.locks.size).toBe(0);
      expect(events.map((e) => e.kind)).toEqual(["error"]);
    }
  });

  it.each([400, 404, 413])("drops a record pushq rejects with %i", async (status) => {
    const { pq, store, server, events } = await deferred(1);
    server.state.down = () => problem(status, "invalid_argument");
    expect(await pq.flush()).toEqual({ delivered: 0, dropped: 1, remaining: 0, errors: 0 });
    expect(events.map((e) => [e.kind, e.arg])).toEqual([["dropped", "rejected: invalid_argument"]]);
    expect(events[0].arg2).toBeInstanceOf(PushqError);
    expect(store.records.size).toBe(0);
    expect(store.locks.size).toBe(0);
  });

  it("concurrent flushes in one client never send a record twice", async () => {
    const { pq, store, server } = await deferred(5);
    const reports = await Promise.all([pq.flush(), pq.flush(), pq.flush()]);
    expect(reports.reduce((n, r) => n + r.delivered, 0)).toBe(5);
    expect(server.posts()).toHaveLength(5);
    expect(store.records.size).toBe(0);
  });

  it("processes at most 500 records per pass", async () => {
    const { pq, store } = setup();
    for (let i = 0; i < 502; i++) {
      const id = `t${i}`;
      store.setJson(recordKey(BASE, "q", id), {
        v: 1, base_url: BASE, queue: "q", task_id: id, request: { task_id: id, path: "/x" },
        saved_at: new Date().toISOString(), may_have_applied: false, attempts: 1, last_error: "x",
      });
    }
    expect(await pq.flush()).toEqual({ delivered: 500, dropped: 0, remaining: 2, errors: 0 });
    expect(await pq.pendingCount()).toBe(2);
  });
});

describe("background flusher", () => {
  it("sends a deferred task about a second later, then stops on close", async () => {
    const { pq, store, server, events } = setup({ fallback: { autoFlush: true, pollIntervalMs: 0 } });
    server.state.down = () => problem(503, "unavailable");
    const r = await pq.enqueue("q", { path: "/x" });
    expect(r.status).toBe("deferred");
    server.state.down = undefined;
    // The record is deleted before onDelivered runs: wait for both.
    await waitFor(() => store.records.size === 0 && events.some((e) => e.kind === "delivered"), 3000);
    expect(events.map((e) => e.kind)).toEqual(["deferred", "delivered"]);
    await pq.close();
    server.state.down = () => problem(503, "unavailable");
    await pq.enqueue("q", { path: "/y" });
    server.state.down = undefined;
    await new Promise((res) => setTimeout(res, 1500));
    expect(store.records.size).toBe(1); // closed: nothing sends it
    expect((await pq.flush()).delivered).toBe(1); // explicit flush still works
  }, 10_000);

  it("backs off while pushq stays down", async () => {
    const { pq, store, server } = setup({ fallback: { autoFlush: true, pollIntervalMs: 0 } });
    server.state.down = () => problem(503, "unavailable");
    await pq.enqueue("q", { path: "/x" });
    const start = server.posts().length;
    await new Promise((res) => setTimeout(res, 3500));
    const passes = server.posts().length - start;
    expect(passes).toBeGreaterThanOrEqual(2); // ~1s and ~3s
    expect(passes).toBeLessThanOrEqual(3);
    expect(store.records.size).toBe(1);
    await pq.close();
  }, 10_000);

  it("recovers saved records at startup", async () => {
    const store = new MemoryStore();
    store.setJson(recordKey(BASE, "q", "t1"), {
      v: 1, base_url: BASE, queue: "q", task_id: "t1", request: { task_id: "t1", path: "/x" },
      saved_at: new Date().toISOString(), may_have_applied: false, attempts: 1, last_error: "x",
    });
    const { pq } = setup({ fallback: { store, autoFlush: true } });
    await waitFor(() => store.records.size === 0, 1000);
    await pq.close();
  });
});

async function waitFor(cond: () => boolean, ms: number) {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error("timed out waiting");
    await new Promise((r) => setTimeout(r, 20));
  }
}
