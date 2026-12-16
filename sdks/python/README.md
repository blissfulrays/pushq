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

`AsyncPushq` mirrors the same surface with `async`/`await`.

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

Errors raise `PushqError` with `.status`, `.code`
(`already_exists`, `not_found`, `failed_precondition`, …), and `.detail`.
