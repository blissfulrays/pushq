// listQueues filters, countQueues, PushqError.isCode, TaskCreate checks,
// malformed webhook secrets and the UUIDv7 helper (no server).
import { describe, expect, it } from "vitest";
import { Pushq, PushqError, sign, verifySignature, WebhookVerificationError } from "../src/index.js";
import { uuidv7 } from "../src/uuid.js";

const QUEUE = {
  name: "q", state: "paused",
  rate_limits: { max_dispatches_per_second: 1, max_burst_size: 1, max_concurrent_dispatches: 1 },
  retry: {}, target: {}, created_at: "2026-01-02T03:04:05Z", updated_at: "2026-01-02T03:04:05Z",
};

function recorder(reply: unknown, status = 200) {
  const calls: { method: string; url: string }[] = [];
  const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ method: init?.method ?? "GET", url: String(input) });
    return new Response(JSON.stringify(reply), { status, headers: { "Content-Type": "application/json" } });
  }) as typeof fetch;
  return { calls, pq: new Pushq({ baseUrl: "http://pushq.test", fetch: fetchFn, retry: false }) };
}

describe("listQueues", () => {
  it("sends state and task_counts and parses taskCount", async () => {
    const { calls, pq } = recorder({ queues: [{ ...QUEUE, task_count: 12 }] });
    const page = await pq.listQueues({ namePrefix: "ig/", state: "paused", taskCounts: true });
    expect(calls[0].url).toBe("http://pushq.test/v1/queues?name_prefix=ig%2F&state=paused&task_counts=true");
    expect(page.items[0].taskCount).toBe(12);
  });

  it("leaves taskCount unset unless requested", async () => {
    const { calls, pq } = recorder({ queues: [QUEUE] });
    const page = await pq.listQueues({ taskCounts: false });
    expect(calls[0].url).toBe("http://pushq.test/v1/queues");
    expect(page.items[0].taskCount).toBeUndefined();
  });
});

describe("countQueues", () => {
  it("calls GET /v1/queues:count", async () => {
    const { calls, pq } = recorder({ total: 6, running: 3, paused: 2, disabled: 1 });
    expect(await pq.countQueues({ namePrefix: "ig/" })).toEqual({ total: 6, running: 3, paused: 2, disabled: 1 });
    expect(calls[0]).toEqual({ method: "GET", url: "http://pushq.test/v1/queues:count?name_prefix=ig%2F" });
    await pq.countQueues();
    expect(calls[1].url).toBe("http://pushq.test/v1/queues:count");
  });
});

describe("PushqError.isCode", () => {
  it("matches the machine code", async () => {
    const { pq } = recorder({ code: "not_found", detail: "no queue" }, 404);
    const err = await pq.getQueue("q").catch((e) => e);
    expect(err).toBeInstanceOf(PushqError);
    expect(err.isCode("not_found")).toBe(true);
    expect(err.isCode("already_exists")).toBe(false);
  });
});

describe("TaskCreate checks", () => {
  const cases: [Record<string, unknown>, RegExp][] = [
    [{ path: "/x", body: "a", jsonBody: {} }, /body or jsonBody, not both/],
    [{ url: "https://e.com/x", path: "/x" }, /url or path, not both/],
    [{ path: "/x", scheduleTime: new Date(), delaySeconds: 5 }, /scheduleTime or delaySeconds, not both/],
    [{ path: "/x", expiresAt: new Date(), expireAfterSeconds: 5 }, /expiresAt or expireAfterSeconds, not both/],
  ];
  it.each(cases)("rejects %o before sending", async (task, msg) => {
    const { calls, pq } = recorder({});
    await expect(pq.createTask("q", task)).rejects.toThrow(msg);
    await expect(pq.createTasks("q", [task])).rejects.toThrow(msg);
    expect(calls).toHaveLength(0);
  });
});

describe("webhook secrets", () => {
  const headers = { "webhook-id": "q/t", "webhook-timestamp": "1700000000", "webhook-signature": "v1,AAAA" };
  it.each(["whsec_!!!not-base64", "whsec_", ""])("a malformed secret %j is a WebhookVerificationError", async (secret) => {
    const err = await verifySignature({ secret, headers, payload: "{}", toleranceSeconds: 0 }).catch((e) => e);
    expect(err).toBeInstanceOf(WebhookVerificationError);
    expect(err.message).toMatch(/invalid secret/);
    await expect(sign(secret, "q/t", 1700000000, "{}")).rejects.toBeInstanceOf(WebhookVerificationError);
  });
});

describe("uuidv7", () => {
  it("has the UUIDv7 format and is a valid task ID", () => {
    const seen = new Set<string>();
    for (let i = 0; i < 200; i++) {
      const id = uuidv7()!;
      expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
      expect(id).toMatch(/^[A-Za-z0-9_-]{1,500}$/);
      seen.add(id);
    }
    expect(seen.size).toBe(200);
  });

  it("encodes the millisecond timestamp in the first 48 bits", () => {
    const ms = Date.UTC(2026, 11, 18, 12, 0, 0, 123);
    const id = uuidv7(ms)!;
    expect(parseInt(id.slice(0, 8) + id.slice(9, 13), 16)).toBe(ms);
  });
});
