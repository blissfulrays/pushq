"""create_queue wire format (no server)."""
import json

import httpx
import pytest

from pushq import Pushq, QueueConfig, RateLimits, Target

TASK = {"id": "t1", "queue": "q", "state": "pending"}


def client(sent):
    def handler(req):
        sent.append(json.loads(req.content))
        if req.url.path.endswith(":batch"):
            return httpx.Response(200, json={"results": [{"task": TASK}]})
        return httpx.Response(201, json=TASK)
    # retry=None: no client-generated task ids, so the bodies are exactly what was passed.
    return Pushq(client=httpx.Client(base_url="http://x", transport=httpx.MockTransport(handler)), retry=None)


def test_create_task_sends_create_queue():
    sent = []
    with client(sent) as pq:
        pq.create_task("q", path="/p", create_queue=QueueConfig(
            rate_limits=RateLimits(max_dispatches_per_second=10),
            target=Target(base_url="https://api.example.com")))
        pq.create_task("q", path="/p", create_queue=QueueConfig())  # server defaults
        pq.create_task("q", path="/p")
    assert sent[0]["create_queue"] == {
        "rate_limits": {"max_dispatches_per_second": 10},
        "target": {"base_url": "https://api.example.com"},
    }
    assert sent[1]["create_queue"] == {}
    assert "create_queue" not in sent[2]


def test_batch_create_queue_goes_on_the_batch():
    sent = []
    with client(sent) as pq:
        pq.create_tasks("q", [{"path": "/a"}], create_queue={"target": {"base_url": "https://x"}})
        with pytest.raises(ValueError):
            pq.create_tasks("q", [{"path": "/a", "create_queue": {}}])
    assert sent[0] == {"tasks": [{"path": "/a"}], "create_queue": {"target": {"base_url": "https://x"}}}


def test_create_queue_hourly_rate_limit():
    sent = []
    with client(sent) as pq:
        pq.create_task("q", path="/p", create_queue=QueueConfig(
            rate_limits=RateLimits(max_dispatches_per_hour=1000, max_concurrent_dispatches=2)))
    assert sent[0]["create_queue"] == {
        "rate_limits": {"max_dispatches_per_hour": 1000, "max_concurrent_dispatches": 2},
    }
