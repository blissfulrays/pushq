# pushq (TypeScript / JavaScript)

Client for [pushq](https://github.com/blissfulrays/pushq) — a self-hosted HTTP push
task queue (open-source alternative to GCP Cloud Tasks). Zero dependencies,
`fetch`-based: works in Node 18+, Bun, Deno, and edge runtimes. The optional
[fallback stores](#fallback-store) live in their own entry points
(`pushq/directory-store` needs `node:fs`; `pushq/s3` needs `@aws-sdk/client-s3`).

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

## Fallback store

If pushq is unreachable or failing, `createTask` rejects once its retries run
out. With a fallback store, `enqueue` saves the task instead and the client
sends it when pushq is back. It is opt-in, and only covers failures on pushq's
side: network errors, timeouts, `429`, `500`, `502`, `503` and `504`. A `400`,
`401`, `404`, a `409` on the first attempt, a validation error or a cancelled
call rejects as usual and saves nothing.

```ts
import { Pushq } from "pushq";
import { DirectoryStore } from "pushq/directory-store";

const pq = new Pushq({
  apiKey: "pq_...",
  fallback: {
    store: new DirectoryStore("/var/lib/myapp/pushq-pending"),
    onDeferred: (info, err) => log.warn("pushq down, saved task", info.taskId, err),
    onDropped: (info, reason) => log.error("saved task dropped", info.taskId, reason),
    onError: (err) => log.error("pushq fallback store", err),
  },
});

const r = await pq.enqueue("account-42", { path: "/hooks/send-message", jsonBody: { userId: 1 } });
if (r.status === "deferred") {
  // Saved; it will be created later with r.taskId. r.error is why.
} else {
  console.log(r.task.id);
}

// Batches: one result per item, "created", "deferred" or "error".
const results = await pq.enqueueTasks("account-42", [{ path: "/a" }, { path: "/b" }]);
```

**`enqueue` vs `createTask`.** `enqueue` takes the same arguments, validates
the same way and uses the same retries. It always gives the task a UUIDv7 ID
when it has none, so a later send can't create it twice. It resolves
`{ status: "created", task }` or `{ status: "deferred", taskId, error }`. If the
task can't be saved either (store error, `StoreFullError`), it rejects with the
original pushq error (the store error is its `cause` and goes to `onError`).
Without a `fallback` option, `enqueue` behaves like `createTask`.
`createTask` itself never uses the store.

**When not to use `DirectoryStore`.** A serverless function or a container
without a persistent volume loses its disk, and the tasks on it. Use
`S3Store` there, or your own store.

### Stores

`DirectoryStore` (`pushq/directory-store`, Node/Bun/Deno) keeps one file per
task in a directory it creates with mode `0700` (files `0600`), written
atomically. Limits: `new DirectoryStore(path, { maxRecords: 10_000, maxBytes:
100 * 1024 * 1024 })` (the defaults). Processes on one machine can share the
directory.

`S3Store` (`pushq/s3`) needs the AWS SDK:

```bash
npm install @aws-sdk/client-s3
```

```ts
import { S3Client } from "@aws-sdk/client-s3";
import { S3Store } from "pushq/s3";

const store = new S3Store({
  bucket: "myapp-pushq",
  prefix: "pushq/",              // default; records at pushq/pending/, locks at pushq/locks/
  client: new S3Client({}),      // default: the standard credential and region chain
  sse: "aws:kms", kmsKeyId: "alias/myapp", // or sse: "AES256"; default: the bucket's setting
  // maxRecords: 100_000,        // default unlimited
});
```

It needs these permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::myapp-pushq/pushq/*" },
    { "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::myapp-pushq",
      "Condition": { "StringLike": { "s3:prefix": "pushq/*" } } }
  ]
}
```

Locks use S3 conditional writes. On an S3-compatible service without them a
lock is always granted, and the task ID still keeps a task from being created
twice. Your own store implements `FallbackStore` (`put`, `get`, `list`,
`delete`, `tryClaim`, `release`, all on bytes) and throws `StoreFullError`
when it is full.

### Sending saved tasks

A background flusher sends saved tasks at startup, about a second after a
deferral (backing off while pushq stays down), and every `pollIntervalMs`
(default 60s; `0` turns idle polling off). Its timers don't keep the process
alive. It sends one task per request without retrying, and stops the pass at
the first failure on pushq's side. `401`/`403` keep the task and go to
`onError`; other `4xx` drop it (`onDropped(info, "rejected: <code>")`).
`onDelivered(info, task, alreadyExisted)` reports each sent task.

```ts
const report = await pq.flush(); // { delivered, dropped, remaining, errors }
await pq.pendingCount();         // tasks in the store
await pq.close();                // stop the background flusher
```

Short-lived processes (scripts, serverless functions, CLIs) should call
`await pq.flush()` before exiting; `autoFlush: false` turns the background
flusher off.

**Retention.** A saved task is dropped after `maxAgeMs` (default 24 hours,
`onDropped(info, "max_age")`) or once its `expiresAt` has passed
(`"expired"`). `delaySeconds` and `expireAfterSeconds` are saved as absolute
times from the first attempt, so a late send keeps the times you asked for.
A task that may have been created before the failure (the response was lost)
is looked up before it is sent again once it is older than
`dedupCheckAfterMs` (default 50 minutes), shortly before pushq's ID dedup
window ends.

**Sharing a store.** Several processes, and clients in other languages (every
pushq SDK uses the same record format), can share a store. A lock per task
keeps two clients from sending the same one at once; each client only sends
the tasks saved for its own `baseUrl`.

**Security.** Saved tasks contain their bodies, headers and any `createQueue`
config, including a target's signing secret. The API key is never saved.
Keep the directory private (it is created `0700`) and use SSE and a
restrictive bucket policy on S3.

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
