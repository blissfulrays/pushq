"""Wire format and models for cooldowns, rate overrides and task expiry (no server)."""
import json
from datetime import datetime, timezone

import httpx
import pytest

import pushq
from pushq import (
    UNSET,
    AsyncPushq,
    Cooldown,
    Pushq,
    Queue,
    QueueStats,
    RateLimitOverride,
    RateLimits,
    Retry,
    Task,
)

QUEUE = {
    "name": "ig/1/dm",
    "state": "running",
    "rate_limits": {
        "max_dispatches_per_second": 500 / 3600, "max_dispatches_per_hour": 500,
        "max_burst_size": 1, "max_concurrent_dispatches": 1,
        "min_dispatches_per_second": 50 / 3600, "min_dispatches_per_hour": 50,
        "override_duration_seconds": 21600,
    },
    "retry": {
        "max_attempts": 5, "max_retry_duration_seconds": 0, "min_backoff_seconds": 0.1,
        "max_backoff_seconds": 3600, "max_doublings": 16, "max_cooldown_seconds": 3600,
        "retry_after_counts_as_attempt": False, "max_retry_after_retries": 100,
    },
    "rate_limit_override": {
        "max_dispatches_per_second": 250 / 3600, "max_dispatches_per_hour": 250,
        "max_burst_size": 1, "expires_at": "2026-12-16T18:00:00Z", "source": "response",
    },
    "effective_rate_limits": {
        "max_dispatches_per_second": 250 / 3600, "max_dispatches_per_hour": 250,
        "max_burst_size": 1, "max_concurrent_dispatches": 1,
    },
    "cooldown_until": "2026-12-16T12:30:00Z",
    "last_cooldown": {"status": 429, "task_id": "dm-1",
                      "started_at": "2026-12-16T12:00:00Z", "until": "2026-12-16T12:30:00Z"},
    "target": {}, "has_signing_secret": False,
}


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def test_queue_model_reads_new_fields():
    q = Queue.from_wire(QUEUE)
    assert q.rate_limits.min_dispatches_per_hour == 50
    assert q.rate_limits.override_duration_seconds == 21600
    assert q.retry.max_cooldown_seconds == 3600
    assert q.retry.retry_after_counts_as_attempt is False
    assert q.retry.max_retry_after_retries == 100
    assert q.rate_limit_override == RateLimitOverride(
        max_dispatches_per_second=250 / 3600, max_dispatches_per_hour=250, max_burst_size=1,
        expires_at=utc(2026, 12, 16, 18), source="response")
    assert q.effective_rate_limits.max_dispatches_per_hour == 250
    assert q.cooldown_until == utc(2026, 12, 16, 12, 30)
    assert q.last_cooldown == Cooldown(status=429, task_id="dm-1",
                                       started_at=utc(2026, 12, 16, 12), until=utc(2026, 12, 16, 12, 30))


def test_queue_model_without_new_fields():
    q = Queue.from_wire({"name": "q", "state": "running", "rate_limits": {}, "retry": {},
                         "rate_limit_override": None, "cooldown_until": None})
    assert q.rate_limit_override is None and q.cooldown_until is None
    assert q.last_cooldown is None and q.effective_rate_limits is None


def test_rate_limits_and_retry_round_trip():
    rl = RateLimits.from_wire(QUEUE["rate_limits"])
    assert RateLimits.from_wire(rl.to_wire()) == rl
    r = Retry.from_wire(QUEUE["retry"])
    assert Retry.from_wire(r.to_wire()) == r
    # Unset fields stay off the wire; False is sent.
    assert Retry(retry_after_counts_as_attempt=False).to_wire() == {"retry_after_counts_as_attempt": False}
    assert RateLimits(max_dispatches_per_hour=500).to_wire() == {"max_dispatches_per_hour": 500}


def test_stats_and_task_models():
    st = QueueStats.from_wire({"state": "running", "expired": 3, "expired_last_1m": 1, "expired_last_1h": 2})
    assert (st.expired, st.expired_last_1m, st.expired_last_1h) == (3, 1, 2)
    assert QueueStats.from_wire({}).expired == 0
    t = Task.from_wire({"id": "a", "queue": "q", "state": "expired",
                        "expires_at": "2026-12-16T12:00:00.123456789Z", "retry_after_retries": 4})
    assert t.state == "expired" and t.retry_after_retries == 4
    assert t.expires_at == utc(2026, 12, 16, 12, 0, 0, 123456)
    t = Task.from_wire({"id": "a", "queue": "q", "state": "pending"})
    assert t.expires_at is None and t.retry_after_retries == 0


def recorder(sent, body=None):
    def handler(req):
        sent.append((req.method, req.url.path, json.loads(req.content) if req.content else None))
        if req.url.path.endswith(":batch"):
            return httpx.Response(200, json={"results": [{"index": 0, "task": {"id": "t", "queue": "q", "state": "pending"}}]})
        if "/tasks" in req.url.path:
            return httpx.Response(201, json={"id": "t", "queue": "q", "state": "pending"})
        return httpx.Response(200, json=body or QUEUE)
    return httpx.MockTransport(handler)


def test_patch_rate_limit_override_set_clear_and_unset():
    sent = []
    with Pushq(client=httpx.Client(base_url="http://x", transport=recorder(sent))) as pq:
        q = pq.patch_queue("ig/1/dm", rate_limit_override=RateLimitOverride(
            max_dispatches_per_hour=250, expires_in_seconds=21600))
        pq.patch_queue("ig/1/dm", rate_limit_override=RateLimitOverride(
            max_dispatches_per_second=2.5, max_burst_size=3, expires_at=datetime(2026, 12, 17, 9)))
        pq.patch_queue("ig/1/dm", rate_limit_override=None)
        pq.patch_queue("ig/1/dm", rate_limits=RateLimits(max_dispatches_per_hour=800))
        pq.patch_queue("ig/1/dm", rate_limit_override={"max_dispatches_per_hour": 100, "expires_in_seconds": 60})
        with pytest.raises(TypeError):
            pq.patch_queue("ig/1/dm", rate_limit_override=5)
    assert q.rate_limit_override.source == "response"
    bodies = [b for _, _, b in sent]
    assert all(m == "PATCH" for m, _, _ in sent)
    assert bodies[0] == {"rate_limit_override": {"max_dispatches_per_hour": 250, "expires_in_seconds": 21600}}
    assert bodies[1] == {"rate_limit_override": {"max_dispatches_per_second": 2.5, "max_burst_size": 3,
                                                 "expires_at": "2026-12-17T09:00:00+00:00"}}
    assert bodies[2] == {"rate_limit_override": None}
    assert bodies[3] == {"rate_limits": {"max_dispatches_per_hour": 800}}
    assert bodies[4] == {"rate_limit_override": {"max_dispatches_per_hour": 100, "expires_in_seconds": 60}}


def test_create_task_and_batch_expiry():
    sent = []
    # retry=None: no client-generated task ids, so the bodies are exactly what was passed.
    with Pushq(client=httpx.Client(base_url="http://x", transport=recorder(sent)), retry=None) as pq:
        pq.create_task("q", path="/p", expires_at=datetime(2026, 12, 17, 9))
        pq.create_task("q", path="/p", expire_after_seconds=3600)
        pq.create_task("q", path="/p", expires_at="2026-12-17T09:00:00Z")
        pq.create_task("q", path="/p")
        pq.create_tasks("q", [{"path": "/a", "expire_after_seconds": 60},
                              {"path": "/b", "expires_at": utc(2026, 12, 17)}, {"path": "/c"}])
        with pytest.raises(ValueError):
            pq.create_task("q", path="/p", expires_at="2026-12-17T09:00:00Z", expire_after_seconds=1)
    bodies = [b for _, _, b in sent]
    assert bodies[0]["expires_at"] == "2026-12-17T09:00:00+00:00"
    assert bodies[1]["expire_after_seconds"] == 3600 and "expires_at" not in bodies[1]
    assert bodies[2]["expires_at"] == "2026-12-17T09:00:00Z"
    assert "expires_at" not in bodies[3] and "expire_after_seconds" not in bodies[3]
    assert bodies[4]["tasks"] == [
        {"path": "/a", "expire_after_seconds": 60},
        {"path": "/b", "expires_at": "2026-12-17T00:00:00+00:00"},
        {"path": "/c"},
    ]


def test_async_patch_and_create():
    import asyncio

    sent = []

    async def run():
        async with AsyncPushq(client=httpx.AsyncClient(base_url="http://x", transport=recorder(sent)),
                              retry=None) as pq:
            q = await pq.patch_queue("q", rate_limit_override=None)
            await pq.patch_queue("q", state="running")
            await pq.create_task("q", path="/p", expire_after_seconds=5)
            return q

    q = asyncio.run(run())
    assert q.cooldown_until is not None
    assert sent[0][2] == {"rate_limit_override": None}
    assert sent[1][2] == {"state": "running"}
    assert sent[2][2] == {"path": "/p", "expire_after_seconds": 5}


def test_exports():
    assert UNSET is pushq.UNSET
    for name in ("RateLimitOverride", "Cooldown", "UNSET"):
        assert name in pushq.__all__
