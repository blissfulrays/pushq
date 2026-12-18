# pushq (Rust)

Async Rust client for [pushq](https://github.com/blissfulrays/pushq), the HTTP
push task queue: enqueue a task and pushq delivers it to your endpoint, with
rate limits, retries, scheduling and signed delivery.

```bash
cargo add pushq
```

Needs Rust 1.88+ and a Tokio runtime (it uses `reqwest`). TLS is rustls by
default; use `default-features = false, features = ["native-tls"]` for the
platform's TLS.

```rust
use pushq::{Client, QueueConfig, RateLimits, Retry, Target, TaskCreate};
use pushq::serde_json::json;

#[tokio::main]
async fn main() -> pushq::Result<()> {
    // The hosted API (https://api.pushqueue.dev).
    let pq = Client::new("pq_...");
    // Self-hosting, or `pushq dev`? Point it at your server instead:
    // let pq = Client::builder().base_url("http://localhost:8080").api_key("pq_...").build()?;

    // Queues are created/updated at runtime — idempotent.
    pq.upsert_queue("account-42", &QueueConfig {
        rate_limits: Some(RateLimits { max_dispatches_per_second: Some(10.0), ..Default::default() }),
        target: Some(Target {
            base_url: Some("https://api.example.com".into()),
            signing_secret: Some("whsec_...".into()),
            ..Default::default()
        }),
        ..Default::default()
    }).await?;

    pq.create_task("account-42", &TaskCreate {
        path: Some("/hooks/send-message".into()),
        json_body: Some(json!({ "user_id": 1 })),     // or TaskCreate::json(&your_struct)
        delay_seconds: Some(3600.0),
        task_id: Some("follow_up_abc".into()),          // dedup
        retry: Some(Retry { max_attempts: Some(3), ..Default::default() }), // per-task override
        // create_queue: Some(QueueConfig { .. }),      // create the queue if missing
        ..Default::default()
    }).await?;
    Ok(())
}
```

`None` always means "not sent": the server default on create, unchanged on a
patch. Every request type implements `Default`, so set only what you need.
To clear a queue's target headers on a patch, send an empty map:
`Target { headers: Some(HashMap::new()), ..Default::default() }`.

### Your own types as the body

```rust
#[derive(serde::Serialize)]
struct SendDm { account_id: i64, text: String }

let task = TaskCreate::to_path("/dm").json(&SendDm { account_id: 42, text: "hi".into() })?;
pq.create_task("account-42", &task).await?;
```

### Batches

```rust
let results = pq.create_tasks("account-42", &[
    TaskCreate::to_path("/a"),
    TaskCreate::to_path("/b"),
]).await?; // up to 500; per-item results, in order
for r in results {
    if let Some(e) = r.error { eprintln!("item {}: {}", r.index, e.code); }
}
```

`create_tasks_with_queue(queue, tasks, &config)` also creates the queue if it
doesn't exist yet.

### Listing and counting queues

```rust
use pushq::{ListQueuesParams, QueueState};

let page = pq.list_queues(&ListQueuesParams {
    name_prefix: Some("tenants/".into()),
    state: Some(QueueState::Paused), // or Running, Disabled
    task_counts: true,               // fills Queue::task_count
    ..Default::default()
}).await?;
for q in &page.queues {
    println!("{} {:?}", q.name, q.task_count);
}

let n = pq.count_queues(Some("tenants/")).await?; // total, running, paused, disabled
```

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```rust
use pushq::{OverrideUpdate, QueuePatch, RateLimitOverride};

let q = "instagram/1784/private_replies";
pq.upsert_queue(q, &QueueConfig {
    rate_limits: Some(RateLimits {
        max_dispatches_per_hour: Some(500),
        min_dispatches_per_hour: Some(50),
        ..Default::default()
    }),
    retry: Some(Retry {
        max_cooldown_seconds: Some(3600.0),
        retry_after_counts_as_attempt: Some(false),
        ..Default::default()
    }),
    target: Some(Target { base_url: Some("https://api.example.com".into()), ..Default::default() }),
    ..Default::default()
}).await?;

// Slow a queue down for 6 hours, then go back to its base rate…
pq.patch_queue(q, &QueuePatch {
    rate_limit_override: Some(OverrideUpdate::Set(RateLimitOverride {
        max_dispatches_per_hour: Some(250),
        expires_in_seconds: Some(21600.0),
        ..Default::default()
    })),
    ..Default::default()
}).await?;
// …or clear the override now (leaving the field `None` changes nothing).
pq.patch_queue(q, &QueuePatch { rate_limit_override: Some(OverrideUpdate::Clear), ..Default::default() }).await?;

let st = pq.get_queue(q).await?;
println!("{:?} {:?}", st.cooldown_until, st.effective_rate_limits.max_dispatches_per_hour);
pq.resume_queue(q).await?; // also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state `expired`.

```rust
pq.create_task(q, &TaskCreate {
    json_body: Some(json!({ "comment_id": "c1" })),
    expire_after_seconds: Some(7.0 * 86400.0), // or expires_at: Some(datetime)
    ..TaskCreate::to_path("/reply")
}).await?;
```

## Retries

Calls that fail because of pushq or the network are retried automatically,
with exponential backoff and full jitter (0.5 s doubling up to 10 s between
attempts), for up to 30 seconds per call. Then the last error is returned,
just as without retries.

- Retried: connection errors (refused, reset, DNS, TLS), timeouts, 502, 503
  and 504, and 500 on everything but `purge_queue` and `run_task`. A 429
  waits for its `Retry-After` (also honoured on 503); if that's longer than
  the time left, the 429 is returned right away. Other 4xx errors are never
  retried.
- `create_task` and `create_tasks` give every task without a `task_id` a
  generated UUIDv7 one (your `TaskCreate` isn't modified), and send the same
  IDs on every attempt, so a retry can't enqueue a task twice. If a retry gets
  `already_exists` because an earlier attempt worked but its response was
  lost, you get the created task back instead of the error. `create_queue`
  does the same with the queue. With retries off, no IDs are generated.
- `delete_task` and `delete_queue` treat `not_found` on a retry as success.
- That recovery only happens when an earlier attempt could have reached
  pushq; after nothing but refused connections or 429s, `already_exists` and
  `not_found` are real and returned as errors.
- `purge_queue` and `run_task` are retried only when the request can't have
  reached pushq (connection refused, DNS failure) or got 429, since repeating
  them isn't harmless.

Dropping a call's future (a `tokio::time::timeout`, a `select!`) stops its
retries. Configure or turn them off on the client; the setting applies to
every call, including `create_task`:

```rust
use std::time::Duration;
use pushq::RetryConfig;

let pq = Client::builder()
    .api_key("pq_...")
    .retry(RetryConfig { max_elapsed: Duration::from_secs(10), ..Default::default() })
    // or .no_retry() for a single attempt per call
    .build()?;
```

## Verify deliveries

`verify_signature` takes the raw body and any header collection: an
`http::HeaderMap` (axum, hyper), a string map, or `(name, value)` pairs.

```rust
use axum::{body::Bytes, http::{HeaderMap, StatusCode}};

async fn send_message(headers: HeaderMap, body: Bytes) -> StatusCode {
    let Ok(id) = pushq::verify_signature("whsec_...", &headers, &body) else {
        return StatusCode::UNAUTHORIZED;
    };
    // id is "queue/task_id": stable across retries, use it as an idempotency key.
    StatusCode::NO_CONTENT
}
```

Timestamps more than 5 minutes off are rejected; `verify_signature_with_tolerance`
changes that.

## Errors

Every call returns `pushq::Result<T>`. API failures are `Error::Api` with
`status`, `code` and `detail`:

```rust
match pq.create_task("q", &task).await {
    Err(e) if e.is_code("already_exists") => { /* same task_id: already enqueued */ }
    Err(e) => return Err(e),
    Ok(t) => println!("enqueued {}", t.id),
}
```

## Development

```bash
cargo test                                   # unit + wire-format tests
PUSHQ_BIN=/path/to/pushq cargo test          # plus end-to-end tests against a real server
```
