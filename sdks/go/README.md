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
