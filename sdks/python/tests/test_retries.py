"""Automatic request retries (mock transport, no server)."""
import asyncio
import json
import re
import socket
import time
from email.utils import format_datetime
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from pushq import AsyncPushq, Pushq, PushqError, Retry, RetryConfig
from pushq._retry import retry_after, uuid7

FAST = RetryConfig(max_elapsed=5, initial_delay=0.001, max_delay=0.005)
TASK = {"id": "t1", "queue": "q", "state": "pending"}
QUEUE = {"name": "q", "state": "running"}


def problem(status, code="internal", headers=None):
    return httpx.Response(status, json={"code": code, "detail": code}, headers=headers or {})


def raises(exc_type):
    def step(req):
        raise exc_type("failed", request=req)
    return step


def refused(req):
    raise httpx.ConnectError("connection refused", request=req) from ConnectionRefusedError(61, "Connection refused")


class Script:
    """A mock transport answering from a list of responses/callables, then a default."""

    def __init__(self, *steps, default=None):
        self.steps = list(steps)
        self.default = default
        self.requests = []

    def __call__(self, req):
        self.requests.append(req)
        step = self.steps.pop(0) if self.steps else self.default
        if callable(step):
            return step(req)
        return step

    def bodies(self):
        return [json.loads(r.content) if r.content else None for r in self.requests]


def client(script, retry=FAST, **kw):
    return Pushq("http://pq.test", client=httpx.Client(transport=httpx.MockTransport(script)), retry=retry, **kw)


def aclient(script, retry=FAST):
    return AsyncPushq("http://pq.test", client=httpx.AsyncClient(transport=httpx.MockTransport(script)), retry=retry)


# --- basic retry behaviour ---


@pytest.mark.parametrize("fail", [
    lambda req: problem(503),
    lambda req: problem(502),
    lambda req: problem(504),
    lambda req: problem(500),
    refused,
    raises(httpx.ReadTimeout),
    raises(httpx.RemoteProtocolError),
    raises(httpx.ReadError),
    raises(httpx.ConnectTimeout),
])
def test_retryable_failure_twice_then_success(fail):
    s = Script(fail, fail, httpx.Response(200, json=QUEUE))
    with client(s) as pq:
        assert pq.get_queue("q").name == "q"
    assert len(s.requests) == 3


def test_async_retryable_failure_twice_then_success():
    s = Script(problem(503), refused, httpx.Response(200, json=QUEUE))

    async def run():
        async with aclient(s) as pq:
            return await pq.get_queue("q")

    assert asyncio.run(run()).name == "q"
    assert len(s.requests) == 3


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422])
def test_no_retry_on_other_4xx(status):
    s = Script(default=problem(status, "invalid_argument"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.get_queue("q")
    assert e.value.status == status and len(s.requests) == 1


def test_429_honours_retry_after():
    s = Script(problem(429, "resource_exhausted", {"Retry-After": "0.2"}), httpx.Response(200, json=QUEUE))
    t0 = time.monotonic()
    with client(s) as pq:
        pq.get_queue("q")
    assert time.monotonic() - t0 >= 0.2
    assert len(s.requests) == 2


def test_429_retry_after_beyond_budget_returns_the_429():
    s = Script(default=problem(429, "resource_exhausted", {"Retry-After": "120"}))
    t0 = time.monotonic()
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.get_queue("q")
    assert e.value.status == 429 and e.value.code == "resource_exhausted"
    assert len(s.requests) == 1 and time.monotonic() - t0 < 1


def test_retry_after_parsing():
    def resp(status, value):
        return httpx.Response(status, headers={"Retry-After": value})

    assert retry_after(resp(429, "3")) == 3
    assert retry_after(resp(503, "1.5")) == 1.5
    assert retry_after(resp(502, "3")) is None
    assert retry_after(resp(429, "soon")) is None
    when = datetime.now(timezone.utc) + timedelta(seconds=30)
    assert 25 < retry_after(resp(429, format_datetime(when, usegmt=True))) <= 30
    past = datetime.now(timezone.utc) - timedelta(seconds=30)
    assert retry_after(resp(429, format_datetime(past, usegmt=True))) == 0


def test_budget_stops_and_surfaces_last_error():
    s = Script(default=problem(503, "unavailable"))
    t0 = time.monotonic()
    with client(s, retry=RetryConfig(max_elapsed=0.1, initial_delay=0.01, max_delay=0.02)) as pq:
        with pytest.raises(PushqError) as e:
            pq.get_queue("q")
    assert e.value.status == 503 and e.value.code == "unavailable"
    assert len(s.requests) > 2
    assert time.monotonic() - t0 < 0.5


def test_budget_reraises_last_transport_error():
    s = Script(default=refused)
    with client(s, retry=RetryConfig(max_elapsed=0.05, initial_delay=0.005, max_delay=0.01)) as pq:
        with pytest.raises(httpx.ConnectError):
            pq.get_queue("q")
    assert len(s.requests) > 1


@pytest.mark.parametrize("retry", [None, RetryConfig(max_elapsed=0)])
def test_disabled_retry_is_a_single_attempt(retry):
    s = Script(default=problem(503))
    with client(s, retry=retry) as pq:
        with pytest.raises(PushqError):
            pq.get_queue("q")
        with pytest.raises(PushqError):
            pq.create_task("q", path="/p")
    assert len(s.requests) == 2
    assert "task_id" not in json.loads(s.requests[1].content)  # no client-generated id


def test_per_call_opt_out():
    s = Script(default=problem(503))
    with client(s) as pq:
        with pytest.raises(PushqError):
            pq.create_task("q", path="/p", request_retry=False)
        with pytest.raises(PushqError):
            pq.create_tasks("q", [{"path": "/p"}], request_retry=False)
    assert len(s.requests) == 2


def test_retry_must_be_a_retry_config():
    with pytest.raises(TypeError, match="RetryConfig"):
        Pushq("http://x", retry=Retry(max_attempts=3))


def test_backoff_grows_with_full_jitter(monkeypatch):
    import pushq._retry as r

    caps = []
    monkeypatch.setattr(r.random, "uniform", lambda lo, hi: caps.append(hi) or 0.0)
    cfg = RetryConfig(max_elapsed=100, initial_delay=0.5, max_delay=10)
    for n in range(8):
        r.backoff(cfg, n)
    assert caps == [0.5, 1, 2, 4, 8, 10, 10, 10]


async def test_cancel_stops_retrying(monkeypatch):
    import pushq._retry as r

    monkeypatch.setattr(r.random, "uniform", lambda lo, hi: hi)  # no lucky short jitter
    s = Script(default=problem(503))
    pq = aclient(s, retry=RetryConfig(max_elapsed=60, initial_delay=5, max_delay=5))
    task = asyncio.ensure_future(pq.get_queue("q"))
    while not s.requests:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(s.requests) == 1
    await pq.aclose()


# --- create_task idempotency ---

UUID7 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


def test_uuid7_format():
    ids = {uuid7() for _ in range(1000)}
    assert len(ids) == 1000
    for i in ids:
        assert UUID7.match(i)
        assert re.match(r"^[A-Za-z0-9_-]{1,500}$", i)
    # The timestamp is the current unix time in ms.
    ms = int(uuid7().replace("-", "")[:12], 16)
    assert abs(ms - time.time() * 1000) < 5000
    # Time-ordered across milliseconds.
    a = uuid7()
    time.sleep(0.002)
    assert uuid7() > a


def echo_task(req):
    body = json.loads(req.content)
    return httpx.Response(201, json=dict(TASK, id=body["task_id"]))


def test_create_task_auto_id_is_reused_on_every_attempt():
    s = Script(problem(503), refused, echo_task)
    headers = {"X-A": "1"}
    with client(s) as pq:
        t = pq.create_task("q", path="/p", headers=headers)
    bodies = [json.loads(r.content) for r in s.requests if r.content]
    assert len(s.requests) == 3 and len(bodies) == 3
    ids = {b["task_id"] for b in bodies}
    assert len(ids) == 1 and UUID7.match(ids.pop())
    assert t.id == bodies[0]["task_id"]
    assert headers == {"X-A": "1"}


def test_create_task_keeps_caller_task_id():
    s = Script(problem(502), echo_task)
    with client(s) as pq:
        assert pq.create_task("q", path="/p", task_id="mine").id == "mine"
    assert [b["task_id"] for b in s.bodies()] == ["mine", "mine"]


def test_create_task_409_after_retry_returns_the_existing_task():
    s = Script(problem(502), problem(409, "already_exists"),
               lambda req: httpx.Response(200, json=dict(TASK, id=req.url.path.rsplit("/", 1)[1])))
    with client(s) as pq:
        t = pq.create_task("q", path="/p")
    sent_id = json.loads(s.requests[0].content)["task_id"]
    assert t.id == sent_id
    assert s.requests[2].method == "GET" and s.requests[2].url.params["view"] == "basic"


def test_create_task_409_on_first_attempt_is_an_error():
    s = Script(problem(409, "already_exists"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.create_task("q", path="/p", task_id="dup")
    assert e.value.is_code("already_exists") and len(s.requests) == 1


def test_create_task_409_after_retry_and_get_fails_returns_the_409():
    s = Script(problem(502), problem(409, "already_exists"), problem(404, "not_found"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.create_task("q", path="/p")
    assert e.value.status == 409


async def test_async_create_task_409_after_retry():
    s = Script(raises(httpx.ReadTimeout), problem(409, "already_exists"),
               lambda req: httpx.Response(200, json=dict(TASK, id=req.url.path.rsplit("/", 1)[1])))
    async with aclient(s) as pq:
        t = await pq.create_task("q", path="/p")
    assert t.id == json.loads(s.requests[1].content)["task_id"]


def test_create_queue_409_after_retry_returns_the_queue():
    s = Script(problem(504), problem(409, "already_exists"), httpx.Response(200, json=QUEUE))
    with client(s) as pq:
        assert pq.create_queue("q").name == "q"
    assert [r.method for r in s.requests] == ["POST", "POST", "GET"]
    s = Script(problem(409, "already_exists"))
    with client(s) as pq:
        with pytest.raises(PushqError):
            pq.create_queue("q")


# --- batch ---


def test_batch_whole_request_retry_and_already_exists_items():
    def batch(req):
        tasks = json.loads(req.content)["tasks"]
        return httpx.Response(200, json={"results": [
            {"index": 0, "error": {"code": "already_exists", "detail": "exists"}},
            {"index": 1, "task": dict(TASK, id=tasks[1]["task_id"])},
            {"index": 2, "error": {"code": "invalid_argument", "detail": "bad"}},
        ]})

    def get(req):
        return httpx.Response(200, json=dict(TASK, id=req.url.path.rsplit("/", 1)[1]))

    s = Script(problem(503), batch, get)
    items = [{"path": "/a"}, {"path": "/b", "task_id": "b"}, {"path": "/c"}]
    with client(s) as pq:
        res = pq.create_tasks("q", items)
    first, second = s.bodies()[0]["tasks"], s.bodies()[1]["tasks"]
    assert first == second
    assert UUID7.match(first[0]["task_id"]) and first[1]["task_id"] == "b"
    assert items == [{"path": "/a"}, {"path": "/b", "task_id": "b"}, {"path": "/c"}]  # not mutated
    assert res[0].error is None and res[0].task.id == first[0]["task_id"]
    assert res[1].task.id == "b"
    assert res[2].error.code == "invalid_argument"
    assert len(s.requests) == 3


def test_batch_already_exists_on_first_attempt_is_untouched():
    s = Script(httpx.Response(200, json={"results": [
        {"index": 0, "error": {"code": "already_exists", "detail": "exists"}}]}))
    with client(s) as pq:
        res = pq.create_tasks("q", [{"path": "/a", "task_id": "dup"}])
    assert res[0].error.code == "already_exists" and len(s.requests) == 1


def test_batch_get_failure_leaves_the_error():
    s = Script(problem(502), httpx.Response(200, json={"results": [
        {"index": 0, "error": {"code": "already_exists", "detail": "exists"}}]}), problem(404, "not_found"))
    with client(s) as pq:
        res = pq.create_tasks("q", [{"path": "/a"}])
    assert res[0].error.code == "already_exists" and res[0].task is None


# --- delete / purge / run ---


def test_delete_404_on_retry_is_success():
    s = Script(problem(502), problem(404, "not_found"))
    with client(s) as pq:
        assert pq.delete_task("q", "t") is None
    s = Script(raises(httpx.RemoteProtocolError), problem(404, "not_found"))
    with client(s) as pq:
        assert pq.delete_queue("q") is None
    s = Script(problem(404, "not_found"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.delete_task("q", "t")
    assert e.value.status == 404


@pytest.mark.parametrize("call", [
    lambda pq: pq.purge_queue("q"),
    lambda pq: pq.run_task("q", "t"),
])
def test_purge_and_run_not_retried_on_5xx_or_timeouts(call):
    for fail in (problem(503), problem(500), problem(502)):
        s = Script(default=fail)
        with client(s) as pq:
            with pytest.raises(PushqError):
                call(pq)
        assert len(s.requests) == 1
    for exc in (httpx.ReadTimeout, httpx.RemoteProtocolError, httpx.ReadError):
        s = Script(default=raises(exc))
        with client(s) as pq:
            with pytest.raises(exc):
                call(pq)
        assert len(s.requests) == 1


@pytest.mark.parametrize("call,body", [
    (lambda pq: pq.purge_queue("q"), QUEUE),
    (lambda pq: pq.run_task("q", "t"), TASK),
])
def test_purge_and_run_retried_when_not_sent_or_429(call, body):
    s = Script(refused, problem(429, "resource_exhausted", {"Retry-After": "0"}), httpx.Response(200, json=body))
    with client(s) as pq:
        call(pq)
    assert len(s.requests) == 3


def test_dns_failure_is_not_sent():
    def dns(req):
        raise httpx.ConnectError("nodename nor servname", request=req) from socket.gaierror(8, "nodename")

    s = Script(dns, httpx.Response(200, json=QUEUE))
    with client(s) as pq:
        pq.purge_queue("q")
    assert len(s.requests) == 2


def test_tls_failure_retried_only_for_safe_calls():
    tls = raises(httpx.ConnectError)
    s = Script(tls, httpx.Response(200, json=QUEUE))
    with client(s) as pq:
        pq.get_queue("q")
    assert len(s.requests) == 2
    s = Script(tls, httpx.Response(200, json=QUEUE))
    with client(s) as pq:
        with pytest.raises(httpx.ConnectError):
            pq.purge_queue("q")


# --- real connection refused (classification of real httpx errors) ---


def closed_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class CountingTransport(httpx.HTTPTransport):
    calls = 0

    def handle_request(self, request):
        self.calls += 1
        return super().handle_request(request)


class AsyncCountingTransport(httpx.AsyncHTTPTransport):
    calls = 0

    async def handle_async_request(self, request):
        self.calls += 1
        return await super().handle_async_request(request)


def test_real_connection_refused_is_retried_for_purge():
    tr = CountingTransport()
    pq = Pushq(f"http://127.0.0.1:{closed_port()}", client=httpx.Client(transport=tr),
               retry=RetryConfig(max_elapsed=0.1, initial_delay=0.005, max_delay=0.01))
    with pytest.raises(httpx.ConnectError):
        pq.purge_queue("q")
    assert tr.calls > 1


async def test_async_real_connection_refused_is_retried_for_run_task():
    tr = AsyncCountingTransport()
    pq = AsyncPushq(f"http://127.0.0.1:{closed_port()}", client=httpx.AsyncClient(transport=tr),
                    retry=RetryConfig(max_elapsed=0.1, initial_delay=0.005, max_delay=0.01))
    with pytest.raises(httpx.ConnectError):
        await pq.run_task("q", "t")
    assert tr.calls > 1
    await pq.aclose()


# --- recovery only when an earlier attempt may have reached the server ---

NOT_REACHED = [
    refused,
    lambda req: problem(429, "resource_exhausted", {"Retry-After": "0"}),
]


@pytest.mark.parametrize("earlier", NOT_REACHED)
def test_409_after_unsent_failures_is_genuine(earlier):
    s = Script(earlier, earlier, problem(409, "already_exists"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.create_task("q", path="/p", task_id="dup")
    assert e.value.status == 409 and len(s.requests) == 3  # no GET

    s = Script(earlier, problem(409, "already_exists"))
    with client(s) as pq:
        with pytest.raises(PushqError):
            pq.create_queue("q")
    assert len(s.requests) == 2

    s = Script(earlier, problem(404, "not_found"))
    with client(s) as pq:
        with pytest.raises(PushqError) as e:
            pq.delete_task("q", "t")
    assert e.value.status == 404

    s = Script(earlier, httpx.Response(200, json={"results": [
        {"index": 0, "error": {"code": "already_exists", "detail": "exists"}}]}))
    with client(s) as pq:
        res = pq.create_tasks("q", [{"path": "/a", "task_id": "dup"}])
    assert res[0].error.code == "already_exists" and len(s.requests) == 2


def test_409_after_mixed_failures_recovers():
    s = Script(refused, problem(503), problem(409, "already_exists"),
               lambda req: httpx.Response(200, json=dict(TASK, id="dup")))
    with client(s) as pq:
        assert pq.create_task("q", path="/p", task_id="dup").id == "dup"


async def test_async_409_after_refused_is_genuine():
    s = Script(refused, problem(409, "already_exists"))
    async with aclient(s) as pq:
        with pytest.raises(PushqError):
            await pq.create_task("q", path="/p", task_id="dup")
    assert len(s.requests) == 2


def test_batch_duplicate_ids_only_first_converts():
    s = Script(problem(502), httpx.Response(200, json={"results": [
        {"index": 0, "error": {"code": "already_exists", "detail": "exists"}},
        {"index": 1, "error": {"code": "already_exists", "detail": "exists"}},
    ]}), lambda req: httpx.Response(200, json=dict(TASK, id="d")))
    with client(s) as pq:
        res = pq.create_tasks("q", [{"path": "/a", "task_id": "d"}, {"path": "/b", "task_id": "d"}])
    assert res[0].task.id == "d" and res[0].error is None
    assert res[1].task is None and res[1].error.code == "already_exists"
    assert len(s.requests) == 3
