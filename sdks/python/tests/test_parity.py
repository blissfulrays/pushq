"""list_queues filters, count_queues, is_code, argument checks, the async
surface and injected clients (mock transport, no server)."""
import asyncio
import json

import httpx
import pytest

from pushq import (
    DEFAULT_BASE_URL,
    AsyncPushq,
    Pushq,
    PushqError,
    Queue,
    QueueCounts,
    RateLimits,
    WebhookVerificationError,
    sign,
    verify_signature,
)

QUEUE = {"name": "q", "state": "running"}
TASK = {"id": "t1", "queue": "q", "state": "pending"}


def recorder(seen):
    def handler(req):
        seen.append(req)
        p = req.url.path
        if p == "/v1/queues:count":
            return httpx.Response(200, json={"total": 6, "running": 3, "paused": 2, "disabled": 1})
        if p == "/v1/queues" and req.method == "GET":
            return httpx.Response(200, json={"queues": [dict(QUEUE, task_count=7)], "next_page_token": "n"})
        if p == "/v1/queues":
            return httpx.Response(201, json=dict(QUEUE, name=json.loads(req.content)["name"]))
        if p.endswith("/tasks") and req.method == "GET":
            return httpx.Response(200, json={"tasks": [TASK]})
        if p.endswith("/tasks"):
            return httpx.Response(201, json=TASK)
        return httpx.Response(200, json=QUEUE)
    return httpx.MockTransport(handler)


def sync_client(seen, **kw):
    return Pushq(client=httpx.Client(base_url="http://x", transport=recorder(seen)), **kw)


def test_list_queues_filters_and_task_count():
    seen = []
    with sync_client(seen) as pq:
        page = pq.list_queues(name_prefix="a/", state="paused", task_counts=True, page_size=5)
        pq.list_queues()
    assert dict(seen[0].url.params) == {"name_prefix": "a/", "state": "paused", "task_counts": "true", "page_size": "5"}
    assert dict(seen[1].url.params) == {}
    assert page.items[0].task_count == 7 and page.next_page_token == "n"
    assert Queue.from_wire(QUEUE).task_count is None


def test_count_queues():
    seen = []
    with sync_client(seen) as pq:
        c = pq.count_queues(name_prefix="tenants/")
        pq.count_queues()
    assert c == QueueCounts(total=6, running=3, paused=2, disabled=1)
    assert seen[0].url.path == "/v1/queues:count"
    assert dict(seen[0].url.params) == {"name_prefix": "tenants/"}
    assert dict(seen[1].url.params) == {}


def test_async_queue_methods():
    seen = []

    async def run():
        async with AsyncPushq(client=httpx.AsyncClient(base_url="http://x", transport=recorder(seen))) as pq:
            q = await pq.create_queue("new", rate_limits=RateLimits(max_dispatches_per_second=2))
            page = await pq.list_queues(state="running", task_counts=True)
            c = await pq.count_queues()
            tasks = await pq.list_tasks("q", state="pending", page_size=2)
            return q, page, c, tasks

    q, page, c, tasks = asyncio.run(run())
    assert q.name == "new"
    assert json.loads(seen[0].content) == {"name": "new", "rate_limits": {"max_dispatches_per_second": 2}}
    assert dict(seen[1].url.params) == {"state": "running", "task_counts": "true"}
    assert page.items[0].task_count == 7 and c.total == 6
    assert dict(seen[3].url.params) == {"state": "pending", "page_size": "2"}
    assert tasks.items[0].id == "t1"


def test_unknown_kwargs_raise_type_error():
    seen = []
    with sync_client(seen) as pq:
        with pytest.raises(TypeError):
            pq.create_queue("q", rate_limit={"x": 1})  # typo

    async def run():
        async with AsyncPushq(client=httpx.AsyncClient(base_url="http://x", transport=recorder(seen))) as pq:
            for call in (lambda: pq.create_task("q", pth="/p"),
                         lambda: pq.list_tasks("q", status="pending"),
                         lambda: pq.create_queue("q", target_url="x"),
                         lambda: pq.list_queues(prefix="a")):
                with pytest.raises(TypeError):
                    await call()

    asyncio.run(run())
    assert seen == []


def test_is_code():
    e = PushqError(409, "already_exists", "dup")
    assert e.is_code("already_exists") and not e.is_code("not_found")


@pytest.mark.parametrize("kwargs,msg", [
    ({"url": "https://a", "path": "/p"}, "url or path"),
    ({"path": "/p", "body": b"x", "json_body": {}}, "body or json_body"),
    ({"path": "/p", "schedule_time": "2030-01-01T00:00:00Z", "delay_seconds": 5}, "schedule_time or delay_seconds"),
    ({"path": "/p", "expires_at": "2030-01-01T00:00:00Z", "expire_after_seconds": 5}, "expires_at or expire_after_seconds"),
])
def test_mutually_exclusive_fields_fail_before_sending(kwargs, msg):
    seen = []
    with sync_client(seen) as pq:
        with pytest.raises(ValueError, match=msg):
            pq.create_task("q", **kwargs)
        with pytest.raises(ValueError, match=msg):
            pq.create_tasks("q", [kwargs])

    async def run():
        async with AsyncPushq(client=httpx.AsyncClient(base_url="http://x", transport=recorder(seen))) as pq:
            with pytest.raises(ValueError, match=msg):
                await pq.create_task("q", **kwargs)

    asyncio.run(run())
    assert seen == []


@pytest.mark.parametrize("secret", ["whsec_abc", "whsec_!!!!", "whsec_dGVzdA=x="])
def test_malformed_whsec_secret_raises_verification_error(secret):
    headers = {"webhook-id": "q/t", "webhook-timestamp": "1700000000", "webhook-signature": "v1,AAAA"}
    with pytest.raises(WebhookVerificationError, match="invalid whsec_ secret"):
        verify_signature(secret, headers, b"{}", now=1_700_000_000)
    with pytest.raises(WebhookVerificationError):
        sign(secret, "q/t", 1_700_000_000, b"{}")


# --- injected httpx clients ---


def test_injected_client_gets_base_url_api_key_and_timeout_per_request():
    seen = []
    http = httpx.Client(base_url="http://ignored", transport=recorder(seen))
    with Pushq("http://pq.example:9000/", api_key="pq_k", timeout=7, client=http) as pq:
        pq.get_queue("a/b")
    req = seen[0]
    assert str(req.url) == "http://pq.example:9000/v1/queues/a%2Fb"
    assert req.headers["authorization"] == "Bearer pq_k"
    assert req.extensions["timeout"] == {"connect": 7, "read": 7, "write": 7, "pool": 7}


def test_injected_client_keeps_its_own_settings_when_none_given():
    seen = []
    http = httpx.Client(base_url="http://mine", headers={"Authorization": "Bearer own"},
                        timeout=3, transport=recorder(seen))
    with Pushq(client=http) as pq:
        pq.get_queue("q")
    req = seen[0]
    assert str(req.url) == "http://mine/v1/queues/q"
    assert req.headers["authorization"] == "Bearer own"
    assert req.extensions["timeout"]["read"] == 3


def test_injected_client_without_base_url_uses_the_hosted_api():
    seen = []
    with Pushq(client=httpx.Client(transport=recorder(seen))) as pq:
        pq.get_queue("q")
    assert str(seen[0].url) == DEFAULT_BASE_URL + "/v1/queues/q"


def test_async_injected_client_settings():
    seen = []

    async def run():
        http = httpx.AsyncClient(transport=recorder(seen))
        async with AsyncPushq("http://pq.example", api_key="pq_k", timeout=4, client=http) as pq:
            await pq.get_queue("q")

    asyncio.run(run())
    assert str(seen[0].url) == "http://pq.example/v1/queues/q"
    assert seen[0].headers["authorization"] == "Bearer pq_k"
    assert seen[0].extensions["timeout"]["read"] == 4


def test_default_timeout_on_own_client():
    with Pushq("http://x") as pq:
        assert pq._http.timeout.read == 30
    with Pushq("http://x", timeout=None) as pq:
        assert pq._http.timeout.read is None
