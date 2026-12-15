import { describe, expect, it } from "vitest";
import { Pushq } from "../src/index.js";

const TASK = {
  id: "t1", queue: "q", state: "pending", url: "/x", method: "POST",
  schedule_time: "2026-01-02T03:04:05Z", created_at: "2026-01-02T03:04:05Z",
  dispatch_deadline_seconds: 600, dispatch_count: 0, response_count: 0,
};

function recordingFetch(bodies: any[]): typeof fetch {
  return (async (_input: RequestInfo | URL, init?: RequestInit) => {
    bodies.push(JSON.parse(String(init?.body)));
    return new Response(JSON.stringify(TASK), { status: 201, headers: { "Content-Type": "application/json" } });
  }) as typeof fetch;
}

class SendDM {
  constructor(public accountId: number, public text: string, public at: Date, public note: string | null = null) {}
}

class Money {
  constructor(private cents: number) {}
  toJSON() {
    return { amount: (this.cents / 100).toFixed(2), currency: "USD" };
  }
}

describe("jsonBody", () => {
  it("accepts typed objects, class instances and toJSON()", async () => {
    const bodies: any[] = [];
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: recordingFetch(bodies) });
    const dm = new SendDM(42, "hi", new Date("2026-01-02T03:04:05Z"));
    await pq.createTask("q", { path: "/dm", jsonBody: dm });
    await pq.createTask("q", { path: "/pay", jsonBody: { price: new Money(950) } });
    expect(bodies[0].json_body).toEqual({ accountId: 42, text: "hi", at: "2026-01-02T03:04:05.000Z", note: null });
    expect(bodies[1].json_body).toEqual({ price: { amount: "9.50", currency: "USD" } });
  });
});

describe("createQueue", () => {
  it("is sent on tasks and batches, and rejected on batch items", async () => {
    const bodies: any[] = [];
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: recordingFetch(bodies) });
    await pq.createTask("q", { path: "/p", createQueue: { rateLimits: { maxDispatchesPerSecond: 10 } } });
    await pq.createTask("q", { path: "/p", createQueue: {} });
    expect(bodies[0].create_queue).toEqual({ rate_limits: { max_dispatches_per_second: 10 } });
    expect(bodies[1].create_queue).toEqual({});
    await expect(pq.createTasks("q", [{ path: "/p", createQueue: {} }])).rejects.toThrow(/options/);
  });

  it("sends an hourly rate limit", async () => {
    const bodies: any[] = [];
    const pq = new Pushq({ baseUrl: "http://pushq.test", fetch: recordingFetch(bodies) });
    await pq.createTask("q", { path: "/p", createQueue: { rateLimits: { maxDispatchesPerHour: 1000 } } });
    expect(bodies[0].create_queue).toEqual({ rate_limits: { max_dispatches_per_hour: 1000 } });
  });
});
