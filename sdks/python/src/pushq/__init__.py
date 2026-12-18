"""pushq — client for the self-hosted HTTP push task queue.

Quickstart::

    from pushq import Pushq, RateLimits, Retry, Target

    pq = Pushq(api_key="pq_...")  # hosted API at https://api.pushqueue.dev
    # self-hosted: Pushq("http://localhost:8080", api_key="pq_...")
    pq.upsert_queue(
        "account-42",
        rate_limits=RateLimits(max_dispatches_per_second=10),
        target=Target(base_url="https://api.example.com"),
    )
    pq.create_task(
        "account-42",
        path="/hooks/send-message",
        json_body={"user_id": 1},
        delay_seconds=3600,
        task_id="follow_up_abc",          # dedup
        retry=Retry(max_attempts=3),      # per-task override
    )
"""
from ._client import DEFAULT_BASE_URL, UNSET, AsyncPushq, Pushq, PushqError
from ._retry import RetryConfig
from ._fallback import (
    AsyncStore,
    DirectoryStore,
    EnqueueItemResult,
    EnqueueResult,
    FallbackConfig,
    FallbackRecordError,
    FlushReport,
    RecordInfo,
    Store,
    StoreFull,
)
from ._models import (
    Attempt,
    BatchError,
    BatchResult,
    Cooldown,
    LastAttempt,
    Page,
    Queue,
    QueueConfig,
    QueueCounts,
    QueueStats,
    RateLimitOverride,
    RateLimits,
    Retry,
    Target,
    Task,
)
from .webhooks import WebhookVerificationError, sign, verify_signature

__version__ = "1.0.0"

__all__ = [
    "DEFAULT_BASE_URL",
    "Pushq",
    "AsyncPushq",
    "PushqError",
    "RetryConfig",
    "FallbackConfig",
    "Store",
    "AsyncStore",
    "DirectoryStore",
    "StoreFull",
    "FallbackRecordError",
    "RecordInfo",
    "EnqueueResult",
    "EnqueueItemResult",
    "FlushReport",
    "RateLimits",
    "RateLimitOverride",
    "Retry",
    "Target",
    "Queue",
    "QueueConfig",
    "QueueCounts",
    "QueueStats",
    "Task",
    "Attempt",
    "BatchResult",
    "BatchError",
    "LastAttempt",
    "Cooldown",
    "UNSET",
    "Page",
    "verify_signature",
    "sign",
    "WebhookVerificationError",
]
