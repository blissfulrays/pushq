// Wire format and parsing for cooldowns, rate overrides and task expiry (no server).
import { describe, expect, it } from "vitest";
import { Pushq } from "../src/index.js";

const QUEUE = {
  name: "ig/1/dm",
  state: "running",
  rate_limits: {
    max_dispatches_per_second: 500 / 3600, max_dispatches_per_hour: 500,
    max_burst_size: 1, max_concurrent_dispatches: 1,
    min_dispatches_per_second: 50 / 3600, min_dispatches_per_hour: 50,
    override_duration_seconds: 21600,
  },
  retry: {
    max_attempts: 5, max_retry_duration_seconds: 0, min_backoff_seconds: 0.1,
    max_backoff_seconds: 3600, max_doublings: 16, max_cooldown_seconds: 3600,
    retry_after_counts_as_attempt: false, max_retry_after_retries: 100,
  },
  rate_limit_override: {
    max_dispatches_per_second: 250 / 3600, max_dispatches_per_hour: 250,
    max_burst_size: 1, expires_at: "2026-12-16T18:00:00Z", source: "response",
  },
  effective_rate_limits: {
    max_dispatches_per_second: 250 / 3600, max_dispatches_per_hour: 250,
    max_burst_size: 1, max_concurrent_dispatches: 1,
  },
  cooldown_until: "2026-12-16T12:30:00Z",
  last_cooldown: {
    status: 429, task_id: "dm-1", started_at: "2026-12-16T12:00:00Z", until: "2026-12-16T12:30:00Z",
  },
  target: { has_signing_secret: false },
  created_at: "2026-12-16T00:00:00Z",
  updated_at: "2026-12-16T00:00:00Z",
};

const TASK = {
  id: "t1", queue: "q", state: "expired", url: "/x", method: "POST",
  schedule_time: "2026-01-02T03:04:05Z", created_at: "2026-01-02T03:04:05Z",
  dispatch_deadline_seconds: 600, dispatch_count: 2, response_count: 2,
  expires_at: "2026-01-09T03:04:05Z", retry_after_retries: 2,
};

const STATS = {
  state: "running", pending: 0, running: 0, succeeded: 1, failed: 0, scheduled_future: 0,
  dispatched_last_1m: 0, errors_last_1m: 0, dispatched_last_1h: 0, errors_last_1h: 0,
  expired: 3, expired_last_1m: 1, expired_last_1h: 2,
};

/** A fetch that records each request's method, URL and parsed body and answers with `reply`. */
function recorder(reply: unknown) {
  const calls: { method: string; url: string; body: any }[] = [];
  const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      method: init?.method ?? "GET",
      url: String(input),
      body: init?.body === undefined ? undefined : JSON.parse(String(init.body)),
    });
    return new Response(JSON.stringify(reply), { status: 200, headers: { "Content-Type": "application/json" } });
  }) as typeof fetch;
  // Retries off: with them on, createTask bodies also carry a generated task_id.
  return { calls, pq: new Pushq({ baseUrl: "http://pushq.test", fetch: fetchFn, retry: false }) };
}

describe("rate limit override on patchQueue", () => {
  it("sets an override", async () => {
    const { calls, pq } = recorder(QUEUE);
    await pq.patchQueue("q", { rateLimitOverride: { maxDispatchesPerHour: 250, expiresInSeconds: 21600 } });
    expect(calls[0].method).toBe("PATCH");
    expect(calls[0].body).toEqual({
      rate_limit_override: { max_dispatches_per_hour: 250, expires_in_seconds: 21600 },
    });
  });

  it("accepts expiresAt as a Date or a string", async () => {
    const { calls, pq } = recorder(QUEUE);
    await pq.patchQueue("q", {
      rateLimitOverride: { maxDispatchesPerSecond: 2, maxBurstSize: 4, expiresAt: new Date("2026-12-17T00:00:00Z") },
    });
    await pq.patchQueue("q", { rateLimitOverride: { maxDispatchesPerSecond: 2, expiresAt: "2026-12-17T00:00:00Z" } });
    expect(calls[0].body.rate_limit_override).toEqual({
      max_dispatches_per_second: 2, max_burst_size: 4, expires_at: "2026-12-17T00:00:00.000Z",
    });
    expect(calls[1].body.rate_limit_override).toEqual({
      max_dispatches_per_second: 2, expires_at: "2026-12-17T00:00:00Z",
    });
  });

  it("sends JSON null to clear it", async () => {
    const { calls, pq } = recorder(QUEUE);
    await pq.patchQueue("q", { rateLimitOverride: null });
    expect(calls[0].body).toEqual({ rate_limit_override: null });
    expect("rate_limit_override" in calls[0].body).toBe(true);
  });

  it("omits it when not given (leave unchanged)", async () => {
    const { calls, pq } = recorder(QUEUE);
    await pq.patchQueue("q", { state: "paused" });
    await pq.patchQueue("q", { state: "paused", rateLimitOverride: undefined });
    expect(calls[0].body).toEqual({ state: "paused" });
    expect(calls[1].body).toEqual({ state: "paused" });
  });
});

describe("queue config fields", () => {
  it("sends the rate factor and Retry-After settings, including false", async () => {
    const { calls, pq } = recorder(QUEUE);
    await pq.upsertQueue("q", {
      rateLimits: { maxDispatchesPerHour: 500, minDispatchesPerHour: 50, overrideDurationSeconds: 3600 },
      retry: { maxCooldownSeconds: 3600, retryAfterCountsAsAttempt: false, maxRetryAfterRetries: 20 },
    });
    await pq.createQueue("q2", { rateLimits: { maxDispatchesPerSecond: 5, minDispatchesPerSecond: 0.5 } });
    expect(calls[0].body).toEqual({
      rate_limits: { max_dispatches_per_hour: 500, min_dispatches_per_hour: 50, override_duration_seconds: 3600 },
      retry: { max_cooldown_seconds: 3600, retry_after_counts_as_attempt: false, max_retry_after_retries: 20 },
    });
    expect(calls[1].body).toEqual({
      name: "q2", rate_limits: { max_dispatches_per_second: 5, min_dispatches_per_second: 0.5 },
    });
  });

  it("keeps retryAfterCountsAsAttempt: false on patch and createQueue", async () => {
    const q = recorder(QUEUE);
    await q.pq.patchQueue("q", { retry: { retryAfterCountsAsAttempt: false } });
    expect(q.calls[0].body).toEqual({ retry: { retry_after_counts_as_attempt: false } });
    const t = recorder(TASK);
    await t.pq.createTask("q", { path: "/p", createQueue: { retry: { retryAfterCountsAsAttempt: false } } });
    expect(t.calls[0].body.create_queue).toEqual({ retry: { retry_after_counts_as_attempt: false } });
  });
});

describe("queue response", () => {
  it("parses the new fields", async () => {
    const { pq } = recorder(QUEUE);
    const q = await pq.getQueue("ig/1/dm");
    expect(q.rateLimits.minDispatchesPerHour).toBe(50);
    expect(q.rateLimits.minDispatchesPerSecond).toBeCloseTo(50 / 3600);
    expect(q.rateLimits.overrideDurationSeconds).toBe(21600);
    expect(q.retry.maxCooldownSeconds).toBe(3600);
    expect(q.retry.retryAfterCountsAsAttempt).toBe(false);
    expect(q.retry.maxRetryAfterRetries).toBe(100);
    expect(q.rateLimitOverride).toEqual({
      maxDispatchesPerSecond: 250 / 3600, maxDispatchesPerHour: 250, maxBurstSize: 1,
      expiresAt: new Date("2026-12-16T18:00:00Z"), source: "response",
    });
    expect(q.effectiveRateLimits).toEqual({
      maxDispatchesPerSecond: 250 / 3600, maxDispatchesPerHour: 250, maxBurstSize: 1, maxConcurrentDispatches: 1,
    });
    expect(q.cooldownUntil).toEqual(new Date("2026-12-16T12:30:00Z"));
    expect(q.lastCooldown).toEqual({
      status: 429, taskId: "dm-1",
      startedAt: new Date("2026-12-16T12:00:00Z"), until: new Date("2026-12-16T12:30:00Z"),
    });
  });

  it("maps null / missing new fields to undefined", async () => {
    const { pq } = recorder({
      ...QUEUE,
      rate_limits: { ...QUEUE.rate_limits, max_dispatches_per_hour: null, min_dispatches_per_hour: null },
      rate_limit_override: null,
      cooldown_until: null,
      last_cooldown: undefined,
      effective_rate_limits: undefined,
    });
    const q = await pq.getQueue("q");
    expect(q.rateLimits.maxDispatchesPerHour).toBeUndefined();
    expect(q.rateLimits.minDispatchesPerHour).toBeUndefined();
    expect(q.rateLimitOverride).toBeUndefined();
    expect(q.cooldownUntil).toBeUndefined();
    expect(q.lastCooldown).toBeUndefined();
    expect(q.effectiveRateLimits).toBeUndefined();
  });
});

describe("task expiry", () => {
  it("sends expiresAt (Date or string) and expireAfterSeconds on createTask", async () => {
    const { calls, pq } = recorder(TASK);
    await pq.createTask("q", { path: "/p", expireAfterSeconds: 7 * 86400 });
    await pq.createTask("q", { path: "/p", expiresAt: new Date("2026-12-23T00:00:00Z") });
    await pq.createTask("q", { path: "/p", expiresAt: "2026-12-23T00:00:00Z" });
    expect(calls[0].body).toEqual({ path: "/p", expire_after_seconds: 604800 });
    expect(calls[1].body).toEqual({ path: "/p", expires_at: "2026-12-23T00:00:00.000Z" });
    expect(calls[2].body).toEqual({ path: "/p", expires_at: "2026-12-23T00:00:00Z" });
  });

  it("sends expiry on each batch item", async () => {
    const { calls, pq } = recorder({ results: [{ index: 0, task: TASK }, { index: 1, task: TASK }] });
    const results = await pq.createTasks("q", [
      { path: "/a", expireAfterSeconds: 60 },
      { path: "/b", expiresAt: new Date("2026-12-23T00:00:00Z") },
    ]);
    expect(calls[0].body.tasks).toEqual([
      { path: "/a", expire_after_seconds: 60 },
      { path: "/b", expires_at: "2026-12-23T00:00:00.000Z" },
    ]);
    expect(results[0].task?.state).toBe("expired");
  });

  it("parses expiresAt and retryAfterRetries on a task", async () => {
    const { pq } = recorder(TASK);
    const t = await pq.getTask("q", "t1");
    expect(t.state).toBe("expired");
    expect(t.expiresAt).toEqual(new Date("2026-01-09T03:04:05Z"));
    expect(t.retryAfterRetries).toBe(2);
  });

  it("defaults retryAfterRetries to 0 and leaves expiresAt unset", async () => {
    const { expires_at, retry_after_retries, ...bare } = TASK;
    const { pq } = recorder({ ...bare, state: "pending" });
    const t = await pq.getTask("q", "t1");
    expect(t.expiresAt).toBeUndefined();
    expect(t.retryAfterRetries).toBe(0);
  });

  it("filters listTasks by state expired", async () => {
    const { calls, pq } = recorder({ tasks: [TASK] });
    const page = await pq.listTasks("q", { state: "expired" });
    expect(calls[0].url).toBe("http://pushq.test/v1/queues/q/tasks?state=expired");
    expect(page.items[0].state).toBe("expired");
  });
});

describe("queue stats", () => {
  it("parses the expired counters", async () => {
    const { pq } = recorder(STATS);
    const s = await pq.queueStats("q");
    expect(s.expired).toBe(3);
    expect(s.expiredLast1m).toBe(1);
    expect(s.expiredLast1h).toBe(2);
  });

  it("defaults them to 0", async () => {
    const { expired, expired_last_1m, expired_last_1h, ...bare } = STATS;
    const { pq } = recorder(bare);
    const s = await pq.queueStats("q");
    expect([s.expired, s.expiredLast1m, s.expiredLast1h]).toEqual([0, 0, 0]);
  });
});
