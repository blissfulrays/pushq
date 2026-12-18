# pushq (Go)

Go client for [pushq](https://github.com/blissfulrays/pushq) — a self-hosted HTTP
push task queue (open-source Cloud Tasks alternative). Stdlib only.

```bash
go get github.com/blissfulrays/pushq/sdks/go
```

```go
import (
    "context"
    pushq "github.com/blissfulrays/pushq/sdks/go"
)

// "" = the hosted API (https://api.pushqueue.dev).
// Self-hosting? Pass your server instead, e.g. "http://localhost:8080".
pq := pushq.New("", "pq_...")
ctx := context.Background()

// Queues are created/updated at runtime — idempotent.
pq.UpsertQueue(ctx, "account-42", pushq.QueueConfig{
    RateLimits: &pushq.RateLimits{MaxDispatchesPerSecond: pushq.Float64(10)},
    Target:     &pushq.Target{BaseURL: "https://api.example.com", SigningSecret: "whsec_..."},
})

pq.CreateTask(ctx, "account-42", pushq.TaskCreate{
    Path:         "/hooks/send-message",
    JSONBody:     map[string]any{"user_id": 1}, // or your own struct (json tags honoured)
    DelaySeconds: pushq.Float64(3600),
    TaskID:       "follow_up_abc",                       // dedup (generated if empty)
    Retry:        &pushq.Retry{MaxAttempts: pushq.Int(3)}, // per-task override
    // CreateQueue: &pushq.QueueConfig{...},             // create the queue if missing
})
```

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```go
q := "instagram/1784/private_replies"
pq.UpsertQueue(ctx, q, pushq.QueueConfig{
    RateLimits: &pushq.RateLimits{MaxDispatchesPerHour: pushq.Int(500), MinDispatchesPerHour: pushq.Int(50)},
    Retry: &pushq.Retry{MaxCooldownSeconds: pushq.Float64(3600),
        RetryAfterCountsAsAttempt: pushq.Bool(false)},
    Target: &pushq.Target{BaseURL: "https://api.example.com"},
})

// Slow a queue down for 6 hours, then go back to its base rate…
pq.PatchQueue(ctx, q, pushq.QueueConfig{RateLimitOverride: &pushq.RateLimitOverride{
    MaxDispatchesPerHour: pushq.Int(250), ExpiresInSeconds: pushq.Float64(21600)}}, "")
// …or clear the override now (leaving both fields unset changes nothing).
pq.PatchQueue(ctx, q, pushq.QueueConfig{ClearRateLimitOverride: true}, "")

st, _ := pq.GetQueue(ctx, q)
fmt.Println(st.CooldownUntil, st.EffectiveRateLimits.MaxDispatchesPerHour)
pq.ResumeQueue(ctx, q) // also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state `expired`.

```go
pq.CreateTask(ctx, q, pushq.TaskCreate{
    Path:               "/reply",
    JSONBody:           map[string]any{"comment_id": "c1"},
    ExpireAfterSeconds: pushq.Float64(7 * 86400), // or ExpiresAt: &t
})
```

### Queues: listing, counting, clearing fields

```go
// Admin key. State filters by run state; TaskCounts fills Queue.TaskCount
// (unfinished tasks).
qs, next, _ := pq.ListQueues(ctx, pushq.ListQueuesParams{
    NamePrefix: "instagram/", State: "paused", TaskCounts: true,
})
n, _ := pq.CountQueues(ctx, "instagram/") // n.Total, n.Running, n.Paused, n.Disabled

// PatchQueue leaves empty fields unchanged; clear them explicitly.
pq.PatchQueue(ctx, q, pushq.QueueConfig{
    Target:               &pushq.Target{ClearHeaders: true, ClearMethod: true}, // also ClearBaseURL, ClearSigningSecret
    ClearDeadLetterQueue: true,
}, "")

t, _ := pq.GetTaskFull(ctx, q, "follow_up_abc")
body, _ := t.Body() // decodes BodyBase64
```

## Retries

The client retries a call automatically when it fails because of pushq or
the network, so a blip doesn't lose a task or need a retry loop of your own:

- connection refused/reset/closed, DNS and TLS handshake failures, timeouts;
- `500`, `502`, `503` and `504`;
- `429`, after its `Retry-After` (if that is longer than the remaining
  budget, the `429` is returned at once).

Other `4xx` errors are never retried. Waits are exponential with full jitter
(from 500ms, at most 10s each, `503`'s `Retry-After` honoured); after 30s in
total the last error is returned unchanged (`*pushq.Error`, or the transport
error). Cancelling `ctx` stops at once, and a retry that wouldn't start
before `ctx`'s deadline isn't made.

Retrying a create can't make a duplicate: `CreateTask` and `CreateTasks`
give each task without a `TaskID` a generated UUIDv7 and resend the same
ids. If an earlier attempt was created but its response was lost, the retry's
`already_exists` is turned into the created task (fetched with `GetTask`);
the same goes for `CreateQueue`, and a `not_found` from a retried
`DeleteTask`/`DeleteQueue` counts as deleted. A conflict on the first
attempt, or after attempts that never reached the server, is still returned.

`PurgeQueue` and `RunTask` aren't safe to repeat, so they are retried only
when the request never reached the server (connection refused, DNS) or got
a `429`.

```go
pq := pushq.New(url, key, pushq.WithRetry(pushq.RetryConfig{
    MaxElapsed:   10 * time.Second, // total budget; 0 disables retries
    InitialDelay: 200 * time.Millisecond,
    MaxDelay:     2 * time.Second,
}))
pq = pushq.New(url, key, pushq.WithoutRetry()) // one attempt per call; no generated task ids
pq = pushq.New(url, key, pushq.WithTimeout(10*time.Second)) // per attempt, default 30s
```

There is no per-call switch: use a second client built `WithoutRetry()` for
calls that must not be retried. `WithTimeout` sets the default HTTP client's
timeout; with `WithHTTPClient`, that client's own `Timeout` applies instead.

## Fallback store

Retries cover blips. For longer outages you can have the client keep tasks
it couldn't create and send them once pushq is reachable again, instead of
returning an error. It is off by default.

```go
st, err := pushq.NewDirectoryStore("/var/lib/myapp/pushq-fallback", pushq.DirectoryStoreOptions{})
if err != nil { /* … */ }
pq := pushq.New(url, key, pushq.WithFallback(pushq.FallbackConfig{
    Store:      st,
    OnDeferred: func(info pushq.FallbackInfo, err error) { log.Printf("pushq down, saved %s: %v", info.TaskID, err) },
    OnDropped:  func(info pushq.FallbackInfo, reason string, err error) { log.Printf("dropped %s: %s", info.TaskID, reason) },
}))
defer pq.Close() // stops the background flusher

res, err := pq.Enqueue(ctx, "emails", pushq.TaskCreate{Path: "/send", JSONBody: msg})
switch {
case err != nil:                              // rejected (4xx, validation), cancelled, or the store failed too
case res.Status == pushq.EnqueueDeferred:     // saved; res.TaskID will be created later
case res.Status == pushq.EnqueueCreated:      // res.Task
}
```

- **`Enqueue` vs `CreateTask`.** Only `Enqueue` and `EnqueueTasks` use the
  store; `CreateTask` always returns errors. A task is saved only when pushq
  is unreachable or failing after the client's retries: a transport error or
  timeout, `429`, `500`, `502`, `503` or `504`. Other `4xx`, validation
  errors and a cancelled `ctx` are returned as usual. A task without a
  `TaskID` always gets a generated UUIDv7 (even with `WithoutRetry()`), so a
  replay can't create it twice. `EnqueueTasks` saves every task when the
  whole batch fails that way, and items that fail with code `internal`;
  other item errors come back as `EnqueueFailed`. If the store can't save a
  task (full, I/O error), `Enqueue` returns a `*pushq.FallbackError` that
  unwraps to the pushq error and the store's error, and nothing was saved.
- **Sending later.** A background goroutine sends saved tasks at startup,
  about a second after a deferral (backing off up to `PollInterval` while
  pushq stays down) and every `PollInterval` (default 60s; negative turns
  polling off). Each record gets one attempt per pass; the pass stops at the
  first sign pushq is still down, or on `401`/`403` (records are kept, and
  `OnError` is called). `DisableAutoFlush: true` turns the goroutine off.
  `pq.Flush(ctx)` runs a pass now and returns a `FlushReport`;
  `pq.PendingCount(ctx)` counts saved tasks.
- **Short-lived processes** (CLIs, jobs, serverless) should call
  `pq.Flush(ctx)` before exiting; nothing runs after the process ends. On
  serverless, a local directory doesn't outlive the instance: use the S3
  store or your own.
- **Retention.** Records older than `MaxAge` (default 24h) are dropped
  (`OnDropped` reason `max_age`), as are tasks whose `ExpiresAt` has passed
  (`expired`) and tasks pushq rejects when they're finally sent
  (`rejected: <code>`, e.g. `rejected: invalid_argument`). A `DelaySeconds`
  or `ExpireAfterSeconds` is saved as an absolute time from the first
  attempt, so a late send keeps your schedule.
- **Duplicates.** If a create may have reached pushq before failing, the
  record is marked; once it is older than `DedupCheckAfter` (default 50m)
  the task is looked up before being resent. A resend that gets
  `already_exists` counts as delivered (`OnDelivered(…, alreadyExisted:
  true)`).
- **Sharing a store.** Several clients and processes (in any pushq SDK —
  the record format is the same) can share one store: each record is claimed
  before it is sent, and records saved for another server URL are skipped.
- **Security.** Records hold the full task (headers, body) and any
  `CreateQueue` config, including a signing secret; never the API key.
  `DirectoryStore` creates its directory `0700` and files `0600`; use SSE on
  S3.

### Stores

`DirectoryStore` keeps one JSON file per record, written atomically, with
limits (`MaxRecords` default 10000, `MaxBytes` default 100 MiB; beyond them
`Enqueue` fails with an error for which `pushq.IsStoreFull` is true).

The S3 store is a separate module, so the client itself stays stdlib-only:

```bash
go get github.com/blissfulrays/pushq/sdks/go/s3store
```

```go
import "github.com/blissfulrays/pushq/sdks/go/s3store"

cfg, _ := config.LoadDefaultConfig(ctx)
st, err := s3store.New(ctx, "my-bucket", s3store.Options{
    Client: s3.NewFromConfig(cfg), // nil: built from the default AWS chain
    Prefix: "pushq/",              // default
    SSE:    "aws:kms", KMSKeyID: "alias/pushq", // or "AES256"
    // MaxRecords: 10000,          // default unlimited
})
pq := pushq.New(url, key, pushq.WithFallback(pushq.FallbackConfig{Store: st}))
```

Records go to `<prefix>pending/<key>.json` and claims to
`<prefix>locks/<key>.lock`, using S3 conditional writes; on an
S3-compatible backend without them, duplicates are still prevented by the
task id. The IAM policy it needs:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
     "Resource": "arn:aws:s3:::my-bucket/pushq/*"},
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::my-bucket",
     "Condition": {"StringLike": {"s3:prefix": "pushq/*"}}}
  ]
}
```

Your own store implements `pushq.Store` (six methods on keys and bytes:
`Put`, `Get`, `List`, `Delete`, `TryClaim`, `Release`).

## Verify deliveries

```go
func handler(w http.ResponseWriter, r *http.Request) {
    body, _ := io.ReadAll(r.Body)
    id, err := pushq.VerifySignature("whsec_...", r.Header, body, pushq.DefaultTolerance) // 5 min
    if err != nil {
        w.WriteHeader(http.StatusUnauthorized)
        return
    }
    _ = id // "queue/task_id" — stable across retries; use as idempotency key
}
```

Every verification failure, including a malformed `whsec_` secret, wraps
`pushq.ErrVerification`.

Errors are `*pushq.Error` with `Status`, `Code`, `Detail`;
`pushq.IsCode(err, "already_exists")` for branching.
