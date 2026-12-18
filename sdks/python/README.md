# pushq (Python)

Client for [pushq](https://github.com/blissfulrays/pushq) — a self-hosted HTTP push
task queue (open-source alternative to GCP Cloud Tasks). Tasks are delivered
as HTTP requests to your endpoints with per-queue rate limits, concurrency
caps, and Cloud Tasks-compatible retry semantics.

```bash
pip install pushq
```

## Enqueue

```python
from pushq import Pushq, RateLimits, Retry, Target

pq = Pushq(api_key="pq_...")  # hosted API at https://api.pushqueue.dev
# Self-hosting? Pushq("http://localhost:8080", api_key="pq_...")

# Queues are created/updated at runtime — idempotent, safe to call on every enqueue.
pq.upsert_queue(
    "account-42",
    rate_limits=RateLimits(max_dispatches_per_second=10, max_concurrent_dispatches=5),
    target=Target(base_url="https://api.example.com",
                  signing_secret="whsec_..."),      # omit to keep the stored secret
)

pq.create_task(
    "account-42",
    path="/hooks/send-message",        # resolved against the queue's base_url
    json_body={"user_id": 1},
    delay_seconds=3600,                # or schedule_time=datetime(...)
    task_id="follow_up_abc",           # optional: dedup (409 on collision)
    retry=Retry(max_attempts=3),       # per-task override of the queue config
)

# Operate queues at runtime
pq.pause_queue("account-42")
pq.resume_queue("account-42")
pq.purge_queue("account-42")
stats = pq.queue_stats("account-42", id_prefix="follow_up_")
print(stats.pending, stats.errors_last_1h)
```

`json_body` also takes Pydantic models (v2 and v1) and dataclasses, at any
depth. Models are dumped in JSON mode by alias, so the receiver gets what
`model.model_dump_json(by_alias=True)` would produce:

```python
from pydantic import BaseModel

class SendMessage(BaseModel):
    user_id: int
    sent_at: datetime

pq.create_task("account-42", path="/hooks/send-message",
               json_body=SendMessage(user_id=1, sent_at=datetime.now(timezone.utc)))
```

Create the queue on the first enqueue instead of upserting it beforehand:
`create_queue` is used only when the queue doesn't exist, and an existing
queue is never changed by it.

```python
from pushq import QueueConfig

pq.create_task("tenants/acme", path="/hooks/sync", json_body=payload,
               create_queue=QueueConfig(rate_limits=RateLimits(max_dispatches_per_second=5),
                                        target=Target(base_url="https://api.example.com")))
```

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```python
from pushq import RateLimitOverride

pq.upsert_queue(
    "instagram/1784/private_replies",
    rate_limits=RateLimits(max_dispatches_per_hour=500, min_dispatches_per_hour=50),
    retry=Retry(max_cooldown_seconds=3600, retry_after_counts_as_attempt=False),
    target=Target(base_url="https://api.example.com"),
)

# Slow a queue down for 6 hours, then go back to its base rate…
pq.patch_queue("instagram/1784/private_replies",
               rate_limit_override=RateLimitOverride(max_dispatches_per_hour=250,
                                                     expires_in_seconds=21600))
# …or clear the override now (None clears; leaving it out changes nothing).
pq.patch_queue("instagram/1784/private_replies", rate_limit_override=None)

q = pq.get_queue("instagram/1784/private_replies")
print(q.cooldown_until, q.effective_rate_limits.max_dispatches_per_hour)
pq.resume_queue("instagram/1784/private_replies")  # also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state `expired`.

```python
pq.create_task("instagram/1784/private_replies", path="/reply",
               json_body={"comment_id": "c1"}, expire_after_seconds=7 * 86400)
# or expires_at=datetime(...); batch items take the same keys.
```

### Listing and counting queues

```python
page = pq.list_queues(name_prefix="tenants/", state="paused", task_counts=True)
for q in page.items:
    print(q.name, q.task_count)        # task_count only with task_counts=True

counts = pq.count_queues(name_prefix="tenants/")
print(counts.total, counts.running, counts.paused, counts.disabled)
```

`AsyncPushq` mirrors the same surface with `async`/`await`.

## Retries

Requests that fail because of pushq or the network are retried
automatically, for up to 30 seconds per call, with exponential backoff and
full jitter (0.5s doubling up to 10s between attempts). Retried:

- connection errors (refused, reset, DNS, TLS handshake) and timeouts;
- `502`, `503`, `504`, and `500`;
- `429`, waiting for `Retry-After` when the server sends it (if that wait
  doesn't fit in what's left of the 30 seconds, the `429` is raised at once).

Other `4xx` errors are never retried. When the time is up, the last error is
raised exactly as without retries (`PushqError`, or the `httpx` exception for
a connection error).

`create_task` and `create_tasks` stay safe to retry: a task without a
`task_id` gets one from the client (a UUIDv7, like the ids the server
assigns) before the first attempt, and every attempt sends the same id. If
an attempt's response was lost and the retry gets `already_exists`, the
client fetches the task and returns it, so you get the task, not an error,
and it's enqueued once. `create_queue` and the deletes recover the same way.

`purge_queue` and `run_task` aren't idempotent, so they're retried only when
the request never reached pushq (connection refused, DNS failure) or got a
`429`.

```python
from pushq import Pushq, RetryConfig

pq = Pushq(api_key="pq_...", retry=RetryConfig(max_elapsed=10))   # shorter budget
pq = Pushq(api_key="pq_...", retry=None)                          # no retries

# One call without retries (and without a client-generated task_id):
pq.create_task("account-42", path="/hooks/x", request_retry=False)
```

`RetryConfig` also takes `initial_delay` and `max_delay` (seconds);
`max_elapsed=0` turns retries off too. `timeout` (default 30s) applies to each
attempt. Cancelling an `AsyncPushq` call stops its retries at once.

`create_task(retry=Retry(...))` is something else: it sets how pushq retries
*delivering* the task to your endpoint.

### Your own httpx client

Pass `client=httpx.Client(...)` (or `httpx.AsyncClient`) to control
transports, proxies or connection pools. `base_url`, `api_key` and `timeout`
given to `Pushq` are still applied to every request; whatever you leave out
comes from the client.

## Fallback store

Retries cover short blips. If pushq can be down for longer than that and
you'd rather not fail the request that's enqueuing, turn on a fallback
store: when a task can't be created because pushq is unreachable or failing,
`enqueue` saves it and the client sends it later.

```python
from pushq import DirectoryStore, FallbackConfig, Pushq

pq = Pushq(api_key="pq_...", fallback=FallbackConfig(store=DirectoryStore("/var/lib/myapp/pushq")))

res = pq.enqueue("account-42", path="/hooks/send-message", json_body={"user_id": 1})
if res.status == "deferred":      # saved; it'll be sent when pushq is back
    log.warning("pushq unavailable, deferred task %s: %s", res.task_id, res.error)
else:                              # "created"
    print(res.task.id)
```

`enqueue` takes the same arguments as `create_task` and first tries exactly
like it, retries included. It saves the task only when the last error is a
connection error, a timeout, `500`, `502`, `503`, `504` or `429`. Any other
error (`400`, `401`, `404`, a `409` on the first attempt, `ValueError` for bad
arguments) is raised as usual, and so is cancellation. If the store can't
save the task (it's full, or the disk or bucket fails), the original pushq
error is raised (the store's error is its `__context__` and goes to
`on_error`). `create_task` itself never uses the store.

Every deferred task has a `task_id` (a UUIDv7 if you didn't give one, even
with `retry=None`), so sending it again can't enqueue it twice: if an attempt
reached pushq but its response was lost, the flusher finds the task instead
of creating another. `delay_seconds` and `expire_after_seconds` are saved as
absolute `schedule_time`/`expires_at`, counted from the first attempt.

`enqueue_tasks(queue, tasks, create_queue=...)` does the same for a batch.
When the whole request fails, every item is saved (with the batch's
`create_queue`) and comes back with `status="deferred"`; if saving fails
partway, nothing is kept and the error is raised. Items that fail on their
own with `internal` are deferred too; other item errors come back as
`status="error"` with `error` set.

### Sending deferred tasks

A background flusher (a daemon thread for `Pushq`; an asyncio task for
`AsyncPushq`, started on its first call inside an event loop) sends what the
store holds: when the client starts, about a second after a task is
deferred (then backing off 1s, 2s, 4s… up to `poll_interval` while pushq
keeps failing), and every `poll_interval` (60s) while idle. It never keeps
the process alive. `close()`/`aclose()` stops it once the record it's
sending is done; `flush()` and `pending_count()` keep working until the
HTTP client is closed, so call them before `close()`.

Short-lived processes (scripts, cron jobs, serverless functions) should
call `pq.flush()` before they exit; it returns a `FlushReport` with
`delivered`, `dropped`, `remaining` and `errors`. `FallbackConfig(...,
auto_flush=False)` turns the background flusher off.

Each pass sends records one at a time, one attempt each, and stops at the
first failure that means pushq is still down. A `401`/`403` keeps the record
and reports to `on_error` (fix the API key; nothing is lost). A record pushq
rejects (`400`, `404`, `413`, …) is dropped, as is one that has expired or is
older than `max_age`.

```python
from pushq import FallbackConfig

FallbackConfig(
    store=store,
    max_age=24 * 3600,          # drop records older than this (seconds)
    poll_interval=60,           # 0: only at startup, after a deferral and on flush()
    dedup_check_after=50 * 60,  # see below
    auto_flush=True,
    on_deferred=lambda info, err: ...,             # info: queue, task_id, saved_at, attempts, key
    on_delivered=lambda info, task, already_existed: ...,
    on_dropped=lambda info, reason, err: ...,      # "expired", "max_age" or "rejected: <code>"
    on_error=lambda err: ...,                      # store and flusher errors
)
```

Exceptions raised by callbacks are ignored. On `AsyncPushq` they may be `async`.
A record whose first attempts may have reached pushq is looked up (`GET`)
before being sent again once it's older than `dedup_check_after`, so a
task that was in fact created isn't created a second time after pushq's
dedup window.

### Retention

Records stay until they're delivered, rejected, expire (their `expires_at`
passes) or reach `max_age` (24 hours by default), then they're deleted and
`on_dropped` is called. `DirectoryStore` also caps the store at 10,000
records and 100 MiB (`max_records`, `max_bytes`); past that, `enqueue`
raises.

### Stores

`DirectoryStore(path)` keeps one JSON file per task in a local directory
(created with mode `0700`, files `0600`, written atomically). Use it on
servers and VMs with a persistent disk. Don't use it where the disk goes
away with the process (serverless functions, ephemeral containers): use
`S3Store` or your own store there.

`S3Store` keeps them in an S3 bucket:

```bash
pip install "pushq[s3]"
```

```python
import boto3
from pushq import FallbackConfig, Pushq
from pushq.s3 import S3Store

store = S3Store("my-bucket", prefix="pushq/", client=boto3.client("s3"), sse="aws:kms")
pq = Pushq(api_key="pq_...", fallback=FallbackConfig(store=store))
```

Without `client`, one is built from the standard AWS credential and region
chain. `sse` is `"AES256"` or `"aws:kms"` (with an optional `kms_key_id`);
`max_records` limits the number of records. Records go to
`<prefix>pending/<key>.json` and claims to `<prefix>locks/<key>.lock`,
using S3 conditional writes. The IAM policy needs:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow",
     "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
     "Resource": "arn:aws:s3:::my-bucket/pushq/*"},
    {"Effect": "Allow",
     "Action": "s3:ListBucket",
     "Resource": "arn:aws:s3:::my-bucket",
     "Condition": {"StringLike": {"s3:prefix": "pushq/*"}}}
  ]
}
```

Your own store implements `put`, `get`, `list`, `delete`, `try_claim` and
`release` on bytes (see `pushq.Store`); `AsyncPushq` also accepts one with
`async` methods (`pushq.AsyncStore`) and runs a synchronous store in a
worker thread. `put` raises `pushq.StoreFull` when the store is full.

### Sharing a store

Any number of processes can share one store (a directory on one machine, or
a bucket and prefix), including pushq clients in other languages: the record
format is the same in every SDK. Each record is claimed before it's sent, so
only one client sends it at a time, and task ids keep a task from being
created twice even if two clients race. A client only sends records saved by
a client with the same base URL.

### Security

Records contain the whole task (headers and body) and any `create_queue`
config, including a target's signing secret. They never contain your API
key. Keep the directory private (`DirectoryStore` creates it `0700`) and
turn on server-side encryption (`sse`) and tight IAM for `S3Store`.

## Verify deliveries (FastAPI)

pushq signs deliveries using the [Standard Webhooks](https://www.standardwebhooks.com)
scheme (`webhook-id`, `webhook-timestamp`, `webhook-signature` headers).

```python
from fastapi import FastAPI, HTTPException, Request
from pushq import verify_signature, WebhookVerificationError

app = FastAPI()

@app.post("/hooks/send-message")
async def send_message(request: Request):
    body = await request.body()
    try:
        # Returns "queue/task_id" — stable across retries, use it as an idempotency key.
        msg_id = verify_signature("whsec_...", request.headers, body)
    except WebhookVerificationError:
        raise HTTPException(status_code=401)
    ...
```

A `whsec_` secret that isn't valid base64 also raises
`WebhookVerificationError`.

Errors raise `PushqError` with `.status`, `.code`
(`already_exists`, `not_found`, `failed_precondition`, …), and `.detail`;
`err.is_code("already_exists")` checks the code. Conflicting arguments
(`url` and `path`, `body` and `json_body`, `schedule_time` and
`delay_seconds`, `expires_at` and `expire_after_seconds`) raise `ValueError`
before anything is sent.
