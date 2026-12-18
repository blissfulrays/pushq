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

## Fallback store

If enqueueing must not fail when pushq is down (a signup flow that
shouldn't error because a welcome email can't be queued), turn on the
fallback store. `enqueue` works like `create_task`, but when pushq is
unreachable or failing *after the client's retries* (connection errors,
timeouts, 500, 502, 503, 504, 429), the task is saved locally and sent
later instead of returning the error:

```rust
use std::time::Duration;
use pushq::{Client, DirectoryStore, Fallback, TaskCreate};

let pq = Client::builder()
    .api_key("pq_...")
    .fallback(
        Fallback::new(DirectoryStore::new("/var/lib/myapp/pushq")?)
            .on_dropped(|info, reason, _| eprintln!("gave up on {}: {reason}", info.task_id)),
    )
    .build()?;

let res = pq.enqueue("emails", &TaskCreate::to_path("/hooks/welcome")).await?;
if res.is_deferred() {
    // Saved; it'll be sent when pushq is back. res.task_id() is its ID.
}
```

- Only outages are saved. 400, 401, 403, 404, `already_exists` and invalid
  arguments are returned as errors, as with `create_task`. Cancelling the
  call (dropping its future) saves nothing.
- Every task gets a `task_id` (a generated UUIDv7 if you don't set one, even
  with retries off), so a task whose first attempt did reach pushq is never
  created twice. `delay_seconds` and `expire_after_seconds` are turned into
  absolute times from the first attempt, so a late send keeps your timing.
- If saving fails (disk full, store limits hit), you get the original pushq
  error and the store error goes to `on_error`.
- `enqueue_tasks` / `enqueue_tasks_with_queue` do the same for batches:
  each item comes back `Created`, `Deferred` or `Failed`. A whole-request
  outage saves every item (all or nothing); items that fail with `internal`
  are saved too.
- Use `create_task` where you'd rather handle the error yourself.

### Sending saved tasks

Built inside a Tokio runtime, the client sends saved tasks in the
background: at startup, about a second after a deferral (backing off while
pushq stays down), and every `poll_interval` (60 s). Without a runtime at
build time, or with `.auto_flush(false)`, nothing runs in the background.
The background task never keeps your process alive, so **short-lived
processes (scripts, CLIs, serverless functions) should call `flush()` before
exiting**:

```rust
let report = pq.flush().await;       // one pass: delivered, dropped, remaining, errors
let waiting = pq.pending_count().await?;
pq.shutdown().await;                 // stop the background flusher (flush() still works)
```

A pass stops early while pushq is still unreachable. A 401/403 keeps the
records and reports `on_error` (a configuration problem, never dropped);
other 4xx responses drop the record with reason `rejected: <code>`.

### Retention

Records are kept for `max_age` (default 24 hours) and then dropped with
reason `max_age`; a task whose `expires_at` has passed is dropped with
reason `expired`. Both call `on_dropped`. A record whose first attempt may
have reached pushq and that is older than `dedup_check_after` (50 minutes)
is looked up before it's sent again.

### Stores

**`DirectoryStore`** keeps records as files in a directory (created with
mode 0700, files 0600, atomic writes). Default limits: 10,000 records and
100 MiB (`.max_records(n)`, `.max_bytes(n)`). Use it on servers with a
persistent disk. Not for serverless functions or containers whose disk
goes away: use S3 or your own store.

**`S3Store`** (feature `s3`) keeps them in a bucket:

```toml
pushq = { version = "1", features = ["s3"] }
```

```rust
use pushq::s3::{S3Store, Sse};

// Standard AWS credential and region chain:
let store = S3Store::from_env("my-bucket").await;
// Or your own client (pushq::s3::aws_sdk_s3 is the matching SDK version):
let store = S3Store::new(aws_sdk_s3::Client::new(&aws_config), "my-bucket")
    .prefix("pushq/")       // the default
    .sse(Sse::Aes256)       // or Sse::Kms { key_id: Some(...) }
    .max_records(50_000);   // unlimited by default
```

Records live at `<prefix>pending/<key>.json`, locks at
`<prefix>locks/<key>.lock` (taken with S3 conditional writes). The
credentials need:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::my-bucket/pushq/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::my-bucket",
      "Condition": { "StringLike": { "s3:prefix": "pushq/*" } }
    }
  ]
}
```

The `s3` feature builds on the crate's minimum Rust version (1.88); Cargo
picks `aws-sdk-s3`/`aws-config` releases that support your toolchain.

**Your own store**: implement the `Store` trait (put, get, list, delete,
try_claim, release over opaque bytes).

### Sharing a store

Several processes can share one store, and so can pushq SDKs in other
languages: the record format and keys are the same everywhere, and a lease
lock per record keeps two clients from sending it at the same time (pushq's
task ID check covers the rest). A client only sends records saved for its
own base URL.

### Security

Records contain the task (URL, headers, body) and any `create_queue`
config, including signing secrets. API keys are never stored. Keep the
directory private (it's created 0700) and use server-side encryption on
S3.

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

# The S3 store's tests, against a local S3 emulator (moto):
moto_server -p 5000 &
PUSHQ_BIN=/path/to/pushq PUSHQ_S3_ENDPOINT=http://127.0.0.1:5000 cargo test --all-features
```
