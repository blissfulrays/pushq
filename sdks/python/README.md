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
