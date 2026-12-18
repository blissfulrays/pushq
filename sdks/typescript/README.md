# pushq (TypeScript / JavaScript)

Client for [pushq](https://github.com/blissfulrays/pushq) — a self-hosted HTTP push
task queue (open-source alternative to GCP Cloud Tasks). Zero dependencies,
`fetch`-based: works in Node 18+, Bun, Deno, and edge runtimes.

```bash
npm install pushq
```

## Enqueue

```ts
import { Pushq } from "pushq";

const pq = new Pushq({ apiKey: "pq_..." }); // hosted API at https://api.pushqueue.dev
// Self-hosting? new Pushq({ baseUrl: "http://localhost:8080", apiKey: "pq_..." })

// Queues are created/updated at runtime — idempotent, safe to call on every enqueue.
await pq.upsertQueue("account-42", {
  rateLimits: { maxDispatchesPerSecond: 10, maxConcurrentDispatches: 5 },
  target: { baseUrl: "https://api.example.com", signingSecret: "whsec_..." },
});

await pq.createTask("account-42", {
  path: "/hooks/send-message",     // resolved against the queue's baseUrl
  jsonBody: { userId: 1 },        // any JSON.stringify-able value: class instances, toJSON(), Zod output
  delaySeconds: 3600,              // or scheduleTime: new Date(...)
  taskId: "follow_up_abc",         // optional: dedup (409 on collision)
  retry: { maxAttempts: 3 },       // per-task override of the queue config
  // createQueue: { rateLimits: { maxDispatchesPerSecond: 10 } }, // create the queue if missing
});

// Operate queues at runtime
await pq.pauseQueue("account-42");
await pq.resumeQueue("account-42");
await pq.purgeQueue("account-42");
const stats = await pq.queueStats("account-42", { idPrefix: "follow_up_" });

// Find queues (admin role)
const paused = await pq.listQueues({ namePrefix: "account-", state: "paused", taskCounts: true });
console.log(paused.items.map((q) => [q.name, q.taskCount])); // taskCount: unfinished tasks
const counts = await pq.countQueues({ namePrefix: "account-" }); // { total, running, paused, disabled }
```

`createTask` rejects before sending when a task sets both of `body`/`jsonBody`,
`url`/`path`, `scheduleTime`/`delaySeconds` or `expiresAt`/`expireAfterSeconds`.

Every method takes an `AbortSignal` (in its options object, or a trailing
`{ signal }`); aborting cancels the call and any retries:

```ts
await pq.getQueue("account-42", { signal: AbortSignal.timeout(5_000) });
```

## Retries

Calls that fail because of pushq or the network are retried automatically:
connection errors (refused, reset, DNS, TLS), per-attempt timeouts
(`timeoutMs`), and `502`/`503`/`504`. `500` is retried too, except on
`purgeQueue` and `runTask`. A `429` waits for its `Retry-After`. Other `4xx`
errors are never retried. Backoff is exponential with full jitter (0.5s
doubling up to 10s), and a call gives up after 30s in total, rejecting with the
last error as it would without retries.

- **`createTask` / `createTasks` are safe to retry.** A task without a `taskId`
  gets a UUIDv7 ID from the client before the first attempt, sent on every
  attempt (your input object isn't changed). If an attempt reached pushq but
  its response was lost, the retry gets `already_exists`, and the client
  returns the task that attempt created instead. In a batch, those items come
  back as tasks.
- `createQueue` returns the queue on such an `already_exists`, and
  `deleteQueue`/`deleteTask` treat `not_found` on a retry as deleted.
- `purgeQueue` and `runTask` are not idempotent, so they are retried only when
  the request never reached the server (connection refused, DNS failure) or
  got a `429`.

```ts
const pq = new Pushq({
  apiKey: "pq_...",
  retry: { maxElapsedMs: 10_000, initialDelayMs: 200, maxDelayMs: 2_000 },
});
new Pushq({ apiKey: "pq_...", retry: false });             // no retries (or maxElapsedMs: 0)
await pq.createTask("account-42", { path: "/x" }, { retry: false }); // this call only
```

On runtimes without Web Crypto (Node 18 without
`--experimental-global-webcrypto`) the client can't generate IDs, so a
`createTask` without a `taskId` is retried only when the request never reached
the server.

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```ts
await pq.upsertQueue("instagram/1784/private_replies", {
  rateLimits: { maxDispatchesPerHour: 500, minDispatchesPerHour: 50 },
  retry: { maxCooldownSeconds: 3600, retryAfterCountsAsAttempt: false },
  target: { baseUrl: "https://api.example.com" },
});

// Slow a queue down for 6 hours, then go back to its base rate…
await pq.patchQueue("instagram/1784/private_replies", {
  rateLimitOverride: { maxDispatchesPerHour: 250, expiresInSeconds: 21600 },
});
// …or clear the override now (null clears; leaving it out changes nothing).
await pq.patchQueue("instagram/1784/private_replies", { rateLimitOverride: null });

const q = await pq.getQueue("instagram/1784/private_replies");
console.log(q.cooldownUntil, q.effectiveRateLimits?.maxDispatchesPerHour);
await pq.resumeQueue("instagram/1784/private_replies"); // also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state `expired`.

```ts
await pq.createTask("instagram/1784/private_replies", {
  path: "/reply",
  jsonBody: { commentId: "c1" },
  expireAfterSeconds: 7 * 86400, // or expiresAt: new Date(...); createTasks items take the same fields
});
```

## Verify deliveries (Express / Hono / edge)

pushq signs deliveries using the [Standard Webhooks](https://www.standardwebhooks.com)
scheme (`webhook-id`, `webhook-timestamp`, `webhook-signature` headers).

```ts
import { verifySignature, WebhookVerificationError } from "pushq";

app.post("/hooks/send-message", async (req, res) => {
  try {
    // Returns "queue/task_id" — stable across retries, use as an idempotency key.
    const id = await verifySignature({
      secret: "whsec_...",
      headers: req.headers,
      payload: rawBody, // the exact raw request body
    });
  } catch (err) {
    return res.status(401).end();
  }
  // ...
});
```

A malformed secret (a `whsec_` value that isn't base64, or an empty one) also
throws `WebhookVerificationError`.

Errors reject with `PushqError` carrying `.status`, `.code`
(`already_exists`, `not_found`, `failed_precondition`, …), and `.detail`;
`err.isCode("not_found")` checks the code.
