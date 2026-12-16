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
    TaskID:       "follow_up_abc",                       // dedup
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

## Verify deliveries

```go
func handler(w http.ResponseWriter, r *http.Request) {
    body, _ := io.ReadAll(r.Body)
    id, err := pushq.VerifySignature("whsec_...", r.Header, body, 5*time.Minute)
    if err != nil {
        w.WriteHeader(http.StatusUnauthorized)
        return
    }
    _ = id // "queue/task_id" — stable across retries; use as idempotency key
}
```

Errors are `*pushq.Error` with `Status`, `Code`, `Detail`;
`pushq.IsCode(err, "already_exists")` for branching.
