// Automatic retries, with a scripted fetch (no server).
import { describe, expect, it } from "vitest";
import { Pushq, PushqError, type PushqOptions } from "../src/index.js";

const TASK = {
  id: "t1", queue: "q", state: "pending", url: "/x", method: "POST",
  schedule_time: "2026-01-02T03:04:05Z", created_at: "2026-01-02T03:04:05Z",
  dispatch_deadline_seconds: 600, dispatch_count: 0, response_count: 0,
};
const QUEUE = {
  name: "q", state: "running",
  rate_limits: { max_dispatches_per_second: 1, max_burst_size: 1, max_concurrent_dispatches: 1 },
  retry: {}, target: {}, created_at: "2026-01-02T03:04:05Z", updated_at: "2026-01-02T03:04:05Z",
};
const UUIDV7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

type Step =
  | { status: number; body?: unknown; headers?: Record<string, string> }
  | Error
  | ((call: Call) => Step);
interface Call { method: string; url: string; body: any }

/** A fetch that answers the n-th request with steps[n] (the last step repeats). */
function scripted(steps: Step[], opts: Omit<PushqOptions, "fetch"> = {}) {
  const calls: Call[] = [];
  const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const call = {
      method: init?.method ?? "GET",
      url: String(input),
      body: init?.body === undefined ? undefined : JSON.parse(String(init.body)),
    };
    calls.push(call);
    let step = steps[Math.min(calls.length - 1, steps.length - 1)];
    while (typeof step === "function") step = step(call);
    if (step instanceof Error) throw step;
    const body = step.body === undefined ? null : JSON.stringify(step.body);
    return new Response(step.status === 204 ? null : body, {
      status: step.status,
      headers: { "Content-Type": "application/json", ...step.headers },
    });
  }) as typeof fetch;
  const pq = new Pushq({
    baseUrl: "http://pushq.test",
    fetch: fetchFn,
    retry: { initialDelayMs: 1, maxDelayMs: 5 },
    ...opts,
  });
  return { calls, pq };
}

const problem = (status: number, code: string) => ({ status, body: { code, detail: code } });
const refused = () => new TypeError("fetch failed", { cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" }) });
const reset = () => new TypeError("fetch failed", { cause: Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }) });

describe("retries", () => {
  it("retries retryable failures, then returns the result", async () => {
    const { calls, pq } = scripted([reset(), problem(503, "unavailable"), { status: 201, body: TASK }]);
    const t = await pq.createTask("q", { path: "/x" });
    expect(t.id).toBe("t1");
    expect(calls).toHaveLength(3);
  });

  it("retries 500, 502 and 504 on safe calls", async () => {
    const { calls, pq } = scripted([problem(500, "internal"), problem(502, "x"), problem(504, "x"), { status: 200, body: QUEUE }]);
    expect((await pq.getQueue("q")).name).toBe("q");
    expect(calls).toHaveLength(4);
  });

  it("sends the same generated task_id on every attempt without mutating the input", async () => {
    const { calls, pq } = scripted([problem(502, "bad_gateway"), problem(503, "unavailable"), { status: 201, body: TASK }]);
    const input = { path: "/x" };
    await pq.createTask("q", input);
    expect(input).toEqual({ path: "/x" });
    const ids = calls.map((c) => c.body.task_id);
    expect(ids[0]).toMatch(UUIDV7);
    expect(ids[0]).toMatch(/^[A-Za-z0-9_-]{1,500}$/);
    expect(new Set(ids).size).toBe(1);
  });

  it("keeps a caller-provided task_id", async () => {
    const { calls, pq } = scripted([problem(503, "unavailable"), { status: 201, body: TASK }]);
    await pq.createTask("q", { taskId: "mine", path: "/x" });
    expect(calls.map((c) => c.body.task_id)).toEqual(["mine", "mine"]);
  });

  it("does not generate a task_id when retries are off", async () => {
    const { calls, pq } = scripted([{ status: 201, body: TASK }], { retry: false });
    await pq.createTask("q", { path: "/x" });
    expect(calls[0].body.task_id).toBeUndefined();
  });

  it("409 on a retry of createTask returns the task created by the lost attempt", async () => {
    const { calls, pq } = scripted([
      problem(502, "bad_gateway"),
      problem(409, "already_exists"),
      (c) => ({ status: 200, body: { ...TASK, id: c.url.split("/").pop()!.split("?")[0] } }),
    ]);
    const t = await pq.createTask("q", { path: "/x" });
    expect(calls[2].method).toBe("GET");
    expect(t.id).toBe(calls[0].body.task_id);
  });

  it("409 on the first attempt is an error", async () => {
    const { calls, pq } = scripted([problem(409, "already_exists")]);
    const err = await pq.createTask("q", { taskId: "dup", path: "/x" }).catch((e) => e);
    expect(err).toBeInstanceOf(PushqError);
    expect(err.status).toBe(409);
    expect(calls).toHaveLength(1);
  });

  it("409 on a retry whose recovery GET fails surfaces the 409", async () => {
    const { pq } = scripted([problem(503, "x"), problem(409, "already_exists"), problem(404, "not_found")]);
    const err = await pq.createTask("q", { path: "/x" }).catch((e) => e);
    expect(err.code).toBe("already_exists");
  });

  it("409 after only connection-refused attempts is a real conflict", async () => {
    const { calls, pq } = scripted([refused(), problem(409, "already_exists")]);
    const err = await pq.createTask("q", { taskId: "taken", path: "/x" }).catch((e) => e);
    expect(err.code).toBe("already_exists");
    expect(calls).toHaveLength(2);
  });

  it("does not retry 400", async () => {
    const { calls, pq } = scripted([problem(400, "invalid_argument"), { status: 201, body: TASK }]);
    await expect(pq.createTask("q", { path: "/x" })).rejects.toMatchObject({ status: 400 });
    expect(calls).toHaveLength(1);
  });

  it("honours Retry-After on 429", async () => {
    const { calls, pq } = scripted([
      { status: 429, body: { code: "resource_exhausted" }, headers: { "Retry-After": "1" } },
      { status: 200, body: QUEUE },
    ]);
    const start = Date.now();
    await pq.getQueue("q");
    expect(Date.now() - start).toBeGreaterThanOrEqual(900);
    expect(calls).toHaveLength(2);
  });

  it("returns the 429 when Retry-After exceeds the budget", async () => {
    const { calls, pq } = scripted([
      { status: 429, body: { code: "resource_exhausted" }, headers: { "Retry-After": "60" } },
      { status: 200, body: QUEUE },
    ]);
    const start = Date.now();
    await expect(pq.getQueue("q")).rejects.toMatchObject({ status: 429, code: "resource_exhausted" });
    expect(Date.now() - start).toBeLessThan(500);
    expect(calls).toHaveLength(1);
  });

  it("stops at maxElapsedMs and surfaces the last error", async () => {
    let n = 0;
    const { calls, pq } = scripted([() => problem(503, `unavailable_${++n}`)], {
      retry: { maxElapsedMs: 100, initialDelayMs: 5, maxDelayMs: 20 },
    });
    const err = await pq.getQueue("q").catch((e) => e);
    expect(err).toBeInstanceOf(PushqError);
    expect(err.status).toBe(503);
    expect(calls.length).toBeGreaterThan(1);
    expect(err.code).toBe(`unavailable_${calls.length}`);
  });

  it("makes a single attempt when disabled", async () => {
    for (const retry of [false, { maxElapsedMs: 0 }] as const) {
      const { calls, pq } = scripted([problem(503, "unavailable"), { status: 200, body: QUEUE }], { retry });
      await expect(pq.getQueue("q")).rejects.toMatchObject({ status: 503 });
      expect(calls).toHaveLength(1);
    }
  });

  it("per-call retry: false on createTask and createTasks", async () => {
    const a = scripted([problem(503, "unavailable"), { status: 201, body: TASK }]);
    await expect(a.pq.createTask("q", { path: "/x" }, { retry: false })).rejects.toMatchObject({ status: 503 });
    expect(a.calls).toHaveLength(1);
    expect(a.calls[0].body.task_id).toBeUndefined();
    const b = scripted([problem(503, "unavailable"), { status: 200, body: { results: [] } }]);
    await expect(b.pq.createTasks("q", [{ path: "/x" }], { retry: false })).rejects.toMatchObject({ status: 503 });
    expect(b.calls).toHaveLength(1);
  });

  it("rethrows a transport error unchanged when retries run out", async () => {
    const e = reset();
    const { pq } = scripted([e], { retry: { maxElapsedMs: 20, initialDelayMs: 5 } });
    await expect(pq.getQueue("q")).rejects.toBe(e);
  });

  it("does not retry purgeQueue or runTask on 503 or a reset", async () => {
    for (const fail of [problem(503, "unavailable"), reset()]) {
      const { calls, pq } = scripted([fail, { status: 200, body: QUEUE }]);
      await expect(pq.purgeQueue("q")).rejects.toBeDefined();
      expect(calls).toHaveLength(1);
      const r = scripted([fail, { status: 200, body: TASK }]);
      await expect(r.pq.runTask("q", "t1")).rejects.toBeDefined();
      expect(r.calls).toHaveLength(1);
    }
  });

  it("retries purgeQueue and runTask on connection refused, DNS failure and 429", async () => {
    const dns = new TypeError("fetch failed", { cause: Object.assign(new Error("getaddrinfo"), { code: "ENOTFOUND" }) });
    const agg = new TypeError("fetch failed", {
      cause: Object.assign(new AggregateError([refused().cause, refused().cause]), { code: undefined }),
    });
    const { calls, pq } = scripted([refused(), dns, agg, { status: 200, body: QUEUE }]);
    expect((await pq.purgeQueue("q")).name).toBe("q");
    expect(calls).toHaveLength(4);
    const r = scripted([{ status: 429, body: { code: "resource_exhausted" } }, { status: 200, body: TASK }]);
    expect((await r.pq.runTask("q", "t1")).id).toBe("t1");
    expect(r.calls).toHaveLength(2);
  });

  it("batch: retries the whole request and fetches items an earlier attempt created", async () => {
    const { calls, pq } = scripted([
      problem(502, "bad_gateway"),
      (c) => ({
        status: 200,
        body: {
          results: [
            { index: 0, error: { code: "already_exists", detail: "exists" } },
            { index: 1, task: { ...TASK, id: c.body.tasks[1].task_id } },
            { index: 2, error: { code: "invalid_argument", detail: "bad" } },
            { index: 3, error: { code: "already_exists", detail: "dup in batch" } },
          ],
        },
      }),
      (c) => ({ status: 200, body: { ...TASK, id: decodeURIComponent(c.url.split("/").pop()!) } }),
    ]);
    const items = [{ path: "/a" }, { path: "/b" }, { path: "/c" }, { path: "/d" }];
    const res = await pq.createTasks("q", items);
    expect(items[0]).toEqual({ path: "/a" });
    const ids = calls[0].body.tasks.map((t: any) => t.task_id);
    expect(ids.every((id: string) => UUIDV7.test(id))).toBe(true);
    expect(calls[1].body.tasks.map((t: any) => t.task_id)).toEqual(ids);
    expect(res[0].task?.id).toBe(ids[0]);
    expect(res[1].task?.id).toBe(ids[1]);
    expect(res[2].error?.code).toBe("invalid_argument");
    expect(res[3].task?.id).toBe(ids[3]);
    expect(calls.filter((c) => c.method === "GET")).toHaveLength(2);
  });

  it("batch: a repeated ID in the batch stays a duplicate on a retry", async () => {
    const { pq } = scripted([
      problem(503, "x"),
      {
        status: 200,
        body: { results: [
          { index: 0, error: { code: "already_exists", detail: "" } },
          { index: 1, error: { code: "already_exists", detail: "" } },
        ] },
      },
      { status: 200, body: { ...TASK, id: "b1" } },
    ]);
    const res = await pq.createTasks("q", [{ taskId: "b1", path: "/b" }, { taskId: "b1", path: "/b" }]);
    expect(res[0].task?.id).toBe("b1");
    expect(res[1].error?.code).toBe("already_exists");
  });

  it("batch: already_exists on the first attempt is untouched", async () => {
    const { calls, pq } = scripted([
      { status: 200, body: { results: [{ index: 0, error: { code: "already_exists", detail: "" } }] } },
    ]);
    const res = await pq.createTasks("q", [{ taskId: "b1", path: "/b" }]);
    expect(res[0].error?.code).toBe("already_exists");
    expect(calls).toHaveLength(1);
  });

  it("delete: 404 on a retry is success, 404 first is an error", async () => {
    const a = scripted([problem(502, "x"), problem(404, "not_found")]);
    await expect(a.pq.deleteTask("q", "t1")).resolves.toBeUndefined();
    await expect(scripted([problem(503, "x"), problem(404, "not_found")]).pq.deleteQueue("q")).resolves.toBeUndefined();
    await expect(scripted([problem(404, "not_found")]).pq.deleteTask("q", "t1")).rejects.toMatchObject({ status: 404 });
  });

  it("createQueue: 409 on a retry returns the queue", async () => {
    const { calls, pq } = scripted([problem(504, "x"), problem(409, "already_exists"), { status: 200, body: QUEUE }]);
    expect((await pq.createQueue("q")).name).toBe("q");
    expect(calls.map((c) => c.method)).toEqual(["POST", "POST", "GET"]);
    await expect(scripted([problem(409, "already_exists")]).pq.createQueue("q")).rejects.toMatchObject({ status: 409 });
  });

  it("times out each attempt and retries", async () => {
    let n = 0;
    const fetchFn = ((_: RequestInfo | URL, init?: RequestInit) => {
      if (++n === 1) {
        return new Promise((_, reject) => init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason)));
      }
      return Promise.resolve(new Response(JSON.stringify(QUEUE), { status: 200 }));
    }) as typeof fetch;
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: fetchFn, timeoutMs: 20, retry: { initialDelayMs: 1 } });
    expect((await pq.getQueue("q")).name).toBe("q");
    expect(n).toBe(2);
  });

  it("a timeout with retries off surfaces as TimeoutError", async () => {
    const fetchFn = ((_: RequestInfo | URL, init?: RequestInit) =>
      new Promise((_, reject) => init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason)))) as typeof fetch;
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: fetchFn, timeoutMs: 20, retry: false });
    await expect(pq.getQueue("q")).rejects.toMatchObject({ name: "TimeoutError" });
  });
});

describe("signal", () => {
  it("is passed to fetch and aborts an in-flight call", async () => {
    const fetchFn = ((_: RequestInfo | URL, init?: RequestInit) =>
      new Promise((_, reject) => init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason)))) as typeof fetch;
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: fetchFn });
    const ctrl = new AbortController();
    const p = pq.getTask("q", "t1", { signal: ctrl.signal });
    ctrl.abort(new Error("stop"));
    await expect(p).rejects.toThrow("stop");
  });

  it("stops retrying while waiting between attempts", async () => {
    const { calls, pq } = scripted([problem(503, "x")], { retry: { initialDelayMs: 10_000, maxDelayMs: 10_000 } });
    const ctrl = new AbortController();
    const p = pq.listTasks("q", { signal: ctrl.signal });
    await new Promise((r) => setTimeout(r, 20));
    ctrl.abort();
    const start = Date.now();
    await expect(p).rejects.toMatchObject({ name: "AbortError" });
    expect(Date.now() - start).toBeLessThan(500);
    expect(calls).toHaveLength(1);
  });

  it("rejects at once when already aborted", async () => {
    const { calls, pq } = scripted([{ status: 200, body: QUEUE }]);
    await expect(pq.getQueue("q", { signal: AbortSignal.abort() })).rejects.toMatchObject({ name: "AbortError" });
    expect(calls).toHaveLength(0);
  });

  it("is accepted by every method", async () => {
    const { calls, pq } = scripted([{ status: 200, body: QUEUE }]);
    const signal = AbortSignal.abort();
    const all: Promise<unknown>[] = [
      pq.upsertQueue("q", {}, { signal }),
      pq.createQueue("q", {}, { signal }),
      pq.getQueue("q", { signal }),
      pq.patchQueue("q", {}, { signal }),
      pq.listQueues({ signal }),
      pq.countQueues({ signal }),
      pq.deleteQueue("q", { signal }),
      pq.pauseQueue("q", { signal }),
      pq.resumeQueue("q", { signal }),
      pq.purgeQueue("q", { signal }),
      pq.queueStats("q", { signal }),
      pq.createTask("q", { path: "/x" }, { signal }),
      pq.createTasks("q", [{ path: "/x" }], { signal }),
      pq.getTask("q", "t1", { signal }),
      pq.listTasks("q", { signal }),
      pq.deleteTask("q", "t1", { signal }),
      pq.runTask("q", "t1", { signal }),
      pq.listAttempts("q", "t1", { signal }),
    ];
    const results = await Promise.allSettled(all);
    expect(results.every((r) => r.status === "rejected" && (r.reason as Error).name === "AbortError")).toBe(true);
    expect(calls).toHaveLength(0);
  });
});
