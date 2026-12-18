"""Fallback store: record format, DirectoryStore, enqueue and the flusher
(mock transport, no server)."""
import asyncio
import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote

import httpx
import pytest

from pushq import (
    AsyncPushq,
    DirectoryStore,
    FallbackConfig,
    FallbackRecordError,
    Pushq,
    PushqError,
    QueueConfig,
    RateLimits,
    RetryConfig,
    StoreFull,
)
from pushq._fallback import (
    _lock_body,
    _lock_expired,
    _lock_fields,
    _lock_owner,
    _Record,
    _Schedule,
    record_key,
)

FIXTURES = Path(__file__).resolve().parents[2] / "testdata" / "fallback"
TINY = RetryConfig(max_elapsed=0.05, initial_delay=0.001, max_delay=0.005)
BASE = "http://pq.test"
UUID7 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
RFC3339_MS = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")


def problem(status, code="internal"):
    return httpx.Response(status, json={"code": code, "detail": code})


def refused(req):
    raise httpx.ConnectError("connection refused", request=req) from ConnectionRefusedError(61, "Connection refused")


def timeout(req):
    raise httpx.ReadTimeout("timed out", request=req)


def protocol_error(req):
    raise httpx.RemoteProtocolError("server disconnected", request=req)


class FakePushq:
    """A tiny pushq: creates tasks (deduplicated by task_id) and serves them.
    ``down`` answers every request; ``create`` answers task creates."""

    def __init__(self):
        self.tasks = {}
        self.requests = []
        self.down = None
        self.create = None
        self.lock = threading.Lock()

    def posts(self):
        return [r for r in self.requests if r.method == "POST"]

    def __call__(self, req):
        with self.lock:
            self.requests.append(req)
        if self.down is not None:
            return self.down(req)
        parts = [unquote(p) for p in req.url.raw_path.decode().split("?")[0].split("/")]
        queue, rest = parts[3], parts[4:]  # /v1/queues/{queue}/...
        if req.method == "POST" and rest == ["tasks"]:
            if self.create is not None:
                return self.create(req)
            return self._create(queue, json.loads(req.content))
        if req.method == "POST" and rest == ["tasks:batch"]:
            results = []
            for i, t in enumerate(json.loads(req.content)["tasks"]):
                r = self._create(queue, t)
                results.append({"index": i, "task": r.json()} if r.status_code == 201
                               else {"index": i, "error": r.json()})
            return httpx.Response(200, json={"results": results})
        if req.method == "GET" and len(rest) == 2:
            t = self.tasks.get((queue, rest[1]))
            return httpx.Response(200, json=t) if t else problem(404, "not_found")
        return problem(404, "not_found")

    def _create(self, queue, body):
        with self.lock:
            key = (queue, body["task_id"])
            if key in self.tasks:
                return problem(409, "already_exists")
            self.tasks[key] = {"id": body["task_id"], "queue": queue, "state": "pending", "body": body}
            return httpx.Response(201, json=self.tasks[key])


class Events:
    def __init__(self):
        self.deferred, self.delivered, self.dropped, self.errors = [], [], [], []

    def cfg(self, store, **kw):
        kw.setdefault("auto_flush", False)
        return FallbackConfig(
            store=store,
            on_deferred=lambda info, err: self.deferred.append((info, err)),
            on_delivered=lambda info, task, existed: self.delivered.append((info, task, existed)),
            on_dropped=lambda info, reason, err: self.dropped.append((info, reason, err)),
            on_error=lambda err: self.errors.append(err),
            **kw,
        )


def client(handler, store=None, retry=TINY, events=None, api_key=None, **kw):
    fb = (events or Events()).cfg(store, **kw) if store is not None else None
    return Pushq(BASE, api_key, client=httpx.Client(transport=httpx.MockTransport(handler)),
                 retry=retry, fallback=fb)


def aclient(handler, store=None, retry=TINY, events=None, **kw):
    fb = (events or Events()).cfg(store, **kw) if store is not None else None
    return AsyncPushq(BASE, client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
                      retry=retry, fallback=fb)


def records(store):
    return {k: json.loads(store.get(k)) for k in store.list()}


def put_record(store, request, *, queue="q", base_url=BASE, saved_at=None, may_have_applied=False,
               attempts=1):
    request = dict(request)
    request.setdefault("path", "/p")
    rec = _Record.new(base_url=base_url, queue=queue, request=request,
                      saved_at=saved_at or datetime.now(timezone.utc),
                      may_have_applied=may_have_applied, attempts=attempts, last_error="503 unavailable")
    store.put(rec.key, rec.to_bytes())
    return rec.key


def locks(store):
    return sorted(n for n in os.listdir(store.path) if n.endswith(".lock"))


@pytest.fixture
def store(tmp_path):
    return DirectoryStore(tmp_path / "fb")


# --- record format v1 ---


def test_fixture_key_parse_and_round_trip():
    data = (FIXTURES / "record-v1.json").read_bytes()
    want_key = (FIXTURES / "record-v1.key").read_text().strip()
    fixture = json.loads(data)
    assert record_key(fixture["base_url"], fixture["queue"], fixture["task_id"]) == want_key
    rec = _Record.parse(data)
    assert rec.key == want_key
    assert rec.queue == "emails/welcome" and rec.task_id == fixture["task_id"]
    assert rec.saved_at == datetime(2026, 12, 18, 14, 0, tzinfo=timezone.utc)
    assert rec.expires_at == datetime(2026, 12, 19, 15, 0, tzinfo=timezone.utc)
    assert rec.may_have_applied is True and rec.attempts == 4
    assert json.loads(rec.to_bytes()) == fixture
    info = rec.info(want_key)
    assert (info.queue, info.task_id, info.attempts, info.key) == (rec.queue, rec.task_id, 4, want_key)


def test_lock_fixture_and_lock_expiry():
    data = (FIXTURES / "lock-v1.json").read_bytes()
    assert _lock_owner(data) == "3f6c2a9e8b7d4c1a"
    assert _lock_fields(data)[1] == datetime(2026, 12, 18, 14, 1, tzinfo=timezone.utc)
    body = json.loads(_lock_body("abc", 60))
    assert set(body) == {"owner", "expires_at"} and RFC3339_MS.match(body["expires_at"])
    assert not _lock_expired(_lock_body("abc", 60))
    assert _lock_expired(_lock_body("abc", -1))
    # Not JSON: expires one lease (60s) after it was written.
    now = datetime.now(timezone.utc)
    assert not _lock_expired(b"{not json", now)
    assert _lock_expired(b"", now - timedelta(seconds=61))
    assert _lock_expired(b"")  # no time known


def test_unknown_fields_are_kept_and_other_versions_rejected():
    fixture = json.loads((FIXTURES / "record-v1.json").read_bytes())
    rec = _Record.parse(json.dumps(dict(fixture, future_field={"x": 1})).encode())
    assert json.loads(rec.to_bytes())["future_field"] == {"x": 1}
    for v in (2, 0, "1", True, None):
        with pytest.raises(FallbackRecordError):
            _Record.parse(json.dumps(dict(fixture, v=v)).encode())
    with pytest.raises(FallbackRecordError):
        _Record.parse(b"\xff not json")
    with pytest.raises(FallbackRecordError):
        _Record.parse(json.dumps(dict(fixture, request="x")).encode())


def test_relative_timing_becomes_absolute_and_no_secrets_stored(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503, "unavailable")
    before = datetime.now(timezone.utc)
    with client(fake, store, api_key="pq_secret_key") as pq:
        res = pq.enqueue("q", path="/p", json_body={"marker": "BODY-MARKER"},
                         delay_seconds=3600, expire_after_seconds=7200,
                         create_queue=QueueConfig(rate_limits=RateLimits(max_dispatches_per_second=3)))
    assert res.status == "deferred" and res.deferred
    (key, rec), = records(store).items()
    req = rec["request"]
    assert "delay_seconds" not in req and "expire_after_seconds" not in req
    assert RFC3339_MS.match(req["schedule_time"]) and RFC3339_MS.match(req["expires_at"])
    sched = datetime.fromisoformat(req["schedule_time"].replace("Z", "+00:00"))
    exp = datetime.fromisoformat(req["expires_at"].replace("Z", "+00:00"))
    assert timedelta(seconds=3599) < sched - before < timedelta(seconds=3605)
    assert exp - sched == timedelta(seconds=3600)
    assert req["create_queue"] == {"rate_limits": {"max_dispatches_per_second": 3}}
    assert req["task_id"] == rec["task_id"] == res.task_id and UUID7.match(res.task_id)
    assert rec["v"] == 1 and rec["base_url"] == BASE and rec["queue"] == "q"
    assert key == record_key(BASE, "q", res.task_id)
    assert rec["last_error"] == "503 unavailable"
    assert RFC3339_MS.match(rec["saved_at"])
    raw = store.get(key)
    assert b"pq_secret_key" not in raw and b"Bearer" not in raw
    assert "BODY-MARKER" not in rec["last_error"]
    # The live request still used the relative fields.
    assert json.loads(fake.requests[0].content)["delay_seconds"] == 3600


# --- DirectoryStore ---


def test_directory_store_basics(tmp_path):
    s = DirectoryStore(tmp_path / "a" / "b")
    assert s.list() == [] and s.get("k1") is None
    s.put("k1", b"one")
    s.put("k2", b"two")
    s.put("k1", b"uno")
    assert sorted(s.list()) == ["k1", "k2"] and s.get("k1") == b"uno"
    s.delete("k1")
    s.delete("k1")  # idempotent
    assert s.list() == ["k2"]
    with pytest.raises(ValueError):
        s.put("../evil", b"x")
    with pytest.raises(ValueError):
        s.get("a/b")


@pytest.mark.skipif(os.name == "nt", reason="POSIX permissions")
def test_directory_store_permissions(tmp_path):
    s = DirectoryStore(tmp_path / "new" / "dir")
    s.put("k", b"x")
    assert (os.stat(s.path).st_mode & 0o777) == 0o700
    assert (os.stat(os.path.join(s.path, "k.json")).st_mode & 0o777) == 0o600
    assert s.try_claim("k", "me", 60)
    assert (os.stat(os.path.join(s.path, "k.lock")).st_mode & 0o777) == 0o600


def test_directory_store_writes_atomically_and_ignores_temp_files(tmp_path, monkeypatch):
    s = DirectoryStore(tmp_path)
    s.put("k", b"old")

    def crash(src, dst):
        raise OSError("disk on fire")

    monkeypatch.setattr(os, "replace", crash)
    with pytest.raises(OSError):
        s.put("k", b"new")
    monkeypatch.undo()
    assert s.get("k") == b"old"
    assert sorted(os.listdir(tmp_path)) == ["k.json"]  # temp file removed
    # Leftover temp files are never listed; old ones are cleaned up.
    fresh, stale = tmp_path / ".k2.aaaa.tmp", tmp_path / ".k3.bbbb.tmp"
    fresh.write_bytes(b"partial")
    stale.write_bytes(b"partial")
    old = time.time() - 2 * 3600
    os.utime(stale, (old, old))
    assert s.list() == ["k"]
    assert fresh.exists() and not stale.exists()


def test_directory_store_limits(tmp_path):
    s = DirectoryStore(tmp_path, max_records=2, max_bytes=1000)
    s.put("a", b"x")
    s.put("b", b"x")
    with pytest.raises(StoreFull):
        s.put("c", b"x")
    s.put("a", b"replaced")  # replacing is always allowed
    s.delete("b")
    with pytest.raises(StoreFull):
        s.put("c", b"x" * 995)
    s.put("c", b"x" * 100)
    assert sorted(s.list()) == ["a", "c"]


def test_directory_store_locks(tmp_path):
    s = DirectoryStore(tmp_path)
    s.put("k", b"x")
    assert s.try_claim("k", "alice", 60)
    assert not s.try_claim("k", "bob", 60)
    assert not s.try_claim("k", "alice", 60)  # not re-entrant
    s.release("k", "bob")  # not bob's: kept
    assert not s.try_claim("k", "bob", 60)
    s.release("k", "alice")
    assert s.try_claim("k", "bob", 60)
    # An expired lock is taken over.
    lock = tmp_path / "k.lock"
    lock.write_bytes(_lock_body("bob", -5))
    assert s.try_claim("k", "carol", 60)
    assert _lock_owner(lock.read_bytes()) == "carol"
    # An unreadable lock (crashed writer) expires a lease after its mtime.
    lock.write_bytes(b"")
    assert not s.try_claim("k", "dave", 60)
    old = time.time() - 61
    os.utime(lock, (old, old))
    assert s.try_claim("k", "dave", 60)
    # delete removes the lock too; lock files aren't records.
    assert s.list() == ["k"]
    s.delete("k")
    assert os.listdir(tmp_path) == []
    s.release("missing", "x")  # best effort, no error


def test_directory_store_claim_race(tmp_path):
    s = DirectoryStore(tmp_path)
    s.put("k", b"x")
    wins = []
    barrier = threading.Barrier(8)

    def claim(i):
        barrier.wait()
        if s.try_claim("k", f"o{i}", 60):
            wins.append(i)

    threads = [threading.Thread(target=claim, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(wins) == 1


# --- enqueue ---


def test_enqueue_created(store):
    fake = FakePushq()
    ev = Events()
    with client(fake, store, events=ev) as pq:
        res = pq.enqueue("q", path="/p")
    assert res.status == "created" and res.created and res.task.id == res.task_id
    assert UUID7.match(res.task_id) and res.error is None
    assert store.list() == [] and ev.deferred == []


@pytest.mark.parametrize("fail,reached", [
    (lambda req: problem(503, "unavailable"), True),
    (lambda req: problem(500), True),
    (lambda req: problem(502), True),
    (lambda req: problem(504), True),
    (lambda req: problem(429, "resource_exhausted"), False),
    (refused, False),
    (timeout, True),
    (protocol_error, True),
])
def test_enqueue_deferred_after_retries(store, fail, reached):
    fake = FakePushq()
    fake.down = fail
    ev = Events()
    with client(fake, store, events=ev) as pq:
        res = pq.enqueue("q", path="/p", task_id="mine")
    assert res.status == "deferred" and res.task_id == "mine" and res.task is None
    assert isinstance(res.error, (PushqError, httpx.TransportError))
    assert len(fake.requests) > 1  # retried first
    (rec,) = records(store).values()
    assert rec["may_have_applied"] is reached
    assert rec["attempts"] == len(fake.requests)
    assert len(ev.deferred) == 1 and ev.deferred[0][1] is res.error
    assert ev.deferred[0][0].task_id == "mine" and ev.deferred[0][0].attempts == rec["attempts"]


def test_enqueue_reached_counts_earlier_attempts(store):
    fake = FakePushq()
    steps = [timeout, refused, refused]
    fake.down = lambda req: steps.pop(0)(req) if steps else refused(req)
    with client(fake, store) as pq:
        assert pq.enqueue("q", path="/p").deferred
    (rec,) = records(store).values()
    assert rec["may_have_applied"] is True


@pytest.mark.parametrize("status,code", [
    (400, "invalid_argument"), (401, "unauthenticated"), (403, "permission_denied"),
    (404, "not_found"), (409, "already_exists"), (413, "payload_too_large"),
])
def test_enqueue_not_deferred_on_client_errors(store, status, code):
    fake = FakePushq()
    fake.create = lambda req: problem(status, code)
    with client(fake, store) as pq:
        with pytest.raises(PushqError) as e:
            pq.enqueue("q", path="/p", task_id="t")
    assert e.value.status == status
    assert store.list() == [] and len(fake.requests) == 1


def test_enqueue_validation_raises_before_sending(store):
    fake = FakePushq()
    with client(fake, store) as pq:
        with pytest.raises(ValueError):
            pq.enqueue("q", url="http://x", path="/p")
        with pytest.raises(TypeError):
            pq.enqueue("q", path="/p", json_body=object())
    assert fake.requests == [] and store.list() == []


async def test_enqueue_cancellation_propagates(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    pq = aclient(fake, store, retry=RetryConfig(max_elapsed=60, initial_delay=5, max_delay=5))
    task = asyncio.ensure_future(pq.enqueue("q", path="/p"))
    while not fake.requests:
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.list() == []
    await pq.aclose()


class BrokenStore(DirectoryStore):
    def __init__(self, path, exc):
        super().__init__(path)
        self.exc = exc

    def put(self, key, data):
        raise self.exc


@pytest.mark.parametrize("exc", [StoreFull("full"), OSError("read-only file system")])
def test_enqueue_store_failure_raises_the_original_error(tmp_path, exc):
    fake = FakePushq()
    fake.down = lambda req: problem(503, "unavailable")
    ev = Events()
    with client(fake, BrokenStore(tmp_path, exc), events=ev) as pq:
        with pytest.raises(PushqError) as e:
            pq.enqueue("q", path="/p")
    assert e.value.status == 503
    assert e.value.__context__ is exc
    assert ev.errors == [exc] and ev.deferred == []


def test_enqueue_without_store_is_create_task():
    fake = FakePushq()
    with client(fake) as pq:
        res = pq.enqueue("q", path="/p")
        assert res.status == "created" and res.task.id == res.task_id
        fake.down = lambda req: problem(503)
        with pytest.raises(PushqError):
            pq.enqueue("q", path="/p")
        assert pq.flush().delivered == 0 and pq.pending_count() == 0


def test_enqueue_generates_task_id_even_without_retries(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    with client(fake, store, retry=None) as pq:
        res = pq.enqueue("q", path="/p")
    assert len(fake.requests) == 1
    sent = json.loads(fake.requests[0].content)["task_id"]
    assert UUID7.match(sent) and res.task_id == sent and res.deferred
    (rec,) = records(store).values()
    assert rec["task_id"] == sent and rec["attempts"] == 1


def test_callback_errors_are_ignored(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)

    def boom(*a):
        raise RuntimeError("callback bug")

    cfg = FallbackConfig(store=store, auto_flush=False, on_deferred=boom, on_delivered=boom,
                         on_dropped=boom, on_error=boom)
    pq = Pushq(BASE, client=httpx.Client(transport=httpx.MockTransport(fake)), retry=TINY, fallback=cfg)
    assert pq.enqueue("q", path="/p").deferred
    fake.down = None
    assert pq.flush().delivered == 1
    pq.close()


def test_enqueue_tasks_whole_request_failure_defers_every_item(store):
    fake = FakePushq()
    fake.down = lambda req: problem(502)
    ev = Events()
    with client(fake, store, events=ev) as pq:
        res = pq.enqueue_tasks("q", [{"path": "/a", "task_id": "a"}, {"path": "/b", "delay_seconds": 60}],
                               create_queue=QueueConfig())
    assert [r.status for r in res] == ["deferred", "deferred"]
    assert res[0].task_id == "a" and UUID7.match(res[1].task_id)
    assert all(isinstance(r.deferred_error, PushqError) for r in res)
    recs = {r["task_id"]: r for r in records(store).values()}
    assert set(recs) == {"a", res[1].task_id}
    assert recs["a"]["request"]["create_queue"] == {}
    assert "schedule_time" in recs[res[1].task_id]["request"]
    assert all(r["may_have_applied"] for r in recs.values())
    assert len(ev.deferred) == 2


def test_enqueue_tasks_store_failure_saves_nothing(tmp_path):
    class FailSecond(DirectoryStore):
        n = 0

        def put(self, key, data):
            FailSecond.n += 1
            if FailSecond.n == 2:
                raise StoreFull("full")
            super().put(key, data)

    store = FailSecond(tmp_path)
    fake = FakePushq()
    fake.down = refused
    ev = Events()
    with client(fake, store, events=ev) as pq:
        with pytest.raises(httpx.ConnectError):
            pq.enqueue_tasks("q", [{"path": "/a"}, {"path": "/b"}, {"path": "/c"}])
    assert store.list() == [] and len(ev.errors) == 1 and ev.deferred == []


def test_enqueue_tasks_per_item_internal_is_deferred(store):
    def batch(req):
        tasks = json.loads(req.content)["tasks"]
        return httpx.Response(200, json={"results": [
            {"index": 0, "task": {"id": tasks[0]["task_id"], "queue": "q", "state": "pending"}},
            {"index": 1, "error": {"code": "internal", "detail": "db hiccup"}},
            {"index": 2, "error": {"code": "invalid_argument", "detail": "bad"}},
        ]})

    ev = Events()
    with client(batch, store, events=ev) as pq:
        res = pq.enqueue_tasks("q", [{"path": "/a"}, {"path": "/b"}, {"path": "/c"}],
                               create_queue={"retry": {"max_attempts": 2}})
    assert [r.status for r in res] == ["created", "deferred", "error"]
    assert res[0].task.id == res[0].task_id
    assert res[1].deferred_error.code == "internal" and res[1].error is None
    assert res[2].error.code == "invalid_argument"
    (rec,) = records(store).values()
    assert rec["task_id"] == res[1].task_id and rec["may_have_applied"] is True
    assert rec["request"]["create_queue"] == {"retry": {"max_attempts": 2}}
    assert rec["request"]["path"] == "/b"


def test_enqueue_tasks_without_store():
    with client(FakePushq()) as pq:
        res = pq.enqueue_tasks("q", [{"path": "/a", "task_id": "x"}, {"path": "/b", "task_id": "x"}])
    assert [r.status for r in res] == ["created", "error"]
    assert res[1].error.code == "already_exists"


# --- flusher ---


def test_flush_delivers(store):
    fake = FakePushq()
    ev = Events()
    k = put_record(store, {"task_id": "t1", "json_body": {"a": 1}})
    with client(fake, store, events=ev) as pq:
        assert pq.pending_count() == 1
        rep = pq.flush()
        assert (rep.delivered, rep.dropped, rep.remaining, rep.errors) == (1, 0, 0, 0)
        assert pq.pending_count() == 0
    assert fake.tasks[("q", "t1")]["body"] == {"task_id": "t1", "json_body": {"a": 1}, "path": "/p"}
    (info, task, existed), = ev.delivered
    assert info.key == k and task.id == "t1" and existed is False
    assert os.listdir(store.path) == []


def test_flush_409_is_already_existed(store):
    fake = FakePushq()
    fake.tasks[("q", "t1")] = {"id": "t1", "queue": "q", "state": "pending"}
    ev = Events()
    put_record(store, {"task_id": "t1"})
    with client(fake, store, events=ev) as pq:
        assert pq.flush().delivered == 1
    assert store.list() == []
    (_, task, existed), = ev.delivered
    assert existed is True and task.id == "t1"
    assert [r.method for r in fake.requests] == ["POST", "GET"]


@pytest.mark.parametrize("fail,reached", [
    (lambda req: problem(503), True),
    (lambda req: problem(429, "resource_exhausted"), False),
    (timeout, True),
    (refused, False),
])
def test_flush_stops_on_deferrable_failure(store, fail, reached):
    fake = FakePushq()
    fake.down = fail
    ev = Events()
    for i in range(3):
        put_record(store, {"task_id": f"t{i}"}, attempts=2)
    with client(fake, store, events=ev) as pq:
        rep = pq.flush()
    assert (rep.delivered, rep.dropped, rep.remaining, rep.errors) == (0, 0, 3, 0)
    assert len(fake.requests) == 1  # stopped: no hammering, no retries
    tried = [r for r in records(store).values() if r["attempts"] == 3]
    assert len(tried) == 1 and tried[0]["may_have_applied"] is reached
    assert ev.errors == [] and ev.dropped == []
    assert locks(store) == []  # released


@pytest.mark.parametrize("status", [401, 403])
def test_flush_keeps_records_on_auth_errors(store, status):
    fake = FakePushq()
    fake.create = lambda req: problem(status, "unauthenticated")
    ev = Events()
    put_record(store, {"task_id": "a"})
    put_record(store, {"task_id": "b"})
    with client(fake, store, events=ev) as pq:
        rep = pq.flush()
    assert rep.errors == 1 and rep.remaining == 2 and len(fake.requests) == 1
    assert len(store.list()) == 2 and locks(store) == []
    assert isinstance(ev.errors[0], PushqError) and ev.errors[0].status == status
    assert ev.dropped == []


@pytest.mark.parametrize("answer", [
    lambda req: problem(501, "not_implemented"),
    lambda req: httpx.Response(302, headers={"Location": "/elsewhere"}),
    lambda req: httpx.Response(201, content=b"<html>not json</html>"),
])
def test_flush_keeps_records_on_unknown_failures(store, answer):
    fake = FakePushq()
    fake.create = answer
    ev = Events()
    put_record(store, {"task_id": "a"})
    put_record(store, {"task_id": "b"})
    with client(fake, store, events=ev) as pq:
        rep = pq.flush()
    assert (rep.errors, rep.remaining, rep.dropped) == (1, 2, 0) and len(fake.requests) == 1
    assert len(store.list()) == 2 and len(ev.errors) == 1 and ev.dropped == []


@pytest.mark.parametrize("status,code", [(400, "invalid_argument"), (404, "not_found"), (413, "too_large")])
def test_flush_drops_rejected_records(store, status, code):
    fake = FakePushq()
    fake.create = lambda req: problem(status, code)
    ev = Events()
    put_record(store, {"task_id": "a"})
    with client(fake, store, events=ev) as pq:
        rep = pq.flush()
    assert rep.dropped == 1 and store.list() == []
    (info, reason, err), = ev.dropped
    assert reason == f"rejected: {code}" and err.status == status and info.task_id == "a"


def test_flush_drops_expired_and_too_old(store):
    fake = FakePushq()
    ev = Events()
    past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    put_record(store, {"task_id": "expired", "expires_at": past})
    put_record(store, {"task_id": "old"}, saved_at=datetime.now(timezone.utc) - timedelta(hours=25))
    put_record(store, {"task_id": "young"}, saved_at=datetime.now(timezone.utc) - timedelta(minutes=50))
    with client(fake, store, events=ev, max_age=3600) as pq:
        rep = pq.flush()
    assert (rep.dropped, rep.delivered) == (2, 1)
    assert sorted((i.task_id, r) for i, r, _ in ev.dropped) == [("expired", "expired"), ("old", "max_age")]
    assert [r.method for r in fake.requests] == ["POST"]


def test_flush_default_max_age_is_24h(store):
    ev = Events()
    put_record(store, {"task_id": "old"}, saved_at=datetime.now(timezone.utc) - timedelta(hours=24, seconds=5))
    put_record(store, {"task_id": "ok"}, saved_at=datetime.now(timezone.utc) - timedelta(hours=23))
    with client(FakePushq(), store, events=ev) as pq:
        rep = pq.flush()
    assert (rep.dropped, rep.delivered) == (1, 1) and ev.dropped[0][1] == "max_age"


def test_flush_dedup_guard(store):
    fake = FakePushq()
    fake.tasks[("q", "there")] = {"id": "there", "queue": "q", "state": "pending"}
    ev = Events()
    old = datetime.now(timezone.utc) - timedelta(seconds=10)
    put_record(store, {"task_id": "there"}, saved_at=old, may_have_applied=True)
    with client(fake, store, events=ev, dedup_check_after=5) as pq:
        assert pq.flush().delivered == 1
    assert [r.method for r in fake.requests] == ["GET"]  # found: no POST
    assert fake.requests[0].url.params["view"] == "basic"
    assert ev.delivered[0][2] is True and ev.delivered[0][1].id == "there"

    # 404 -> sent; young records and may_have_applied=False skip the GET.
    fake.requests.clear()
    put_record(store, {"task_id": "missing"}, saved_at=old, may_have_applied=True)
    put_record(store, {"task_id": "young"}, may_have_applied=True)
    put_record(store, {"task_id": "unsent"}, saved_at=old, may_have_applied=False)
    with client(fake, store, events=ev, dedup_check_after=5) as pq:
        assert pq.flush().delivered == 3
    gets = [r.url.path for r in fake.requests if r.method == "GET"]
    assert gets == ["/v1/queues/q/tasks/missing"]
    assert len(fake.posts()) == 3


def test_flush_dedup_guard_failure_is_a_send_failure(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    old = datetime.now(timezone.utc) - timedelta(seconds=10)
    put_record(store, {"task_id": "a"}, saved_at=old, may_have_applied=True)
    with client(fake, store, dedup_check_after=5) as pq:
        rep = pq.flush()
    assert rep.remaining == 1 and [r.method for r in fake.requests] == ["GET"]
    (rec,) = records(store).values()
    assert rec["attempts"] == 2 and rec["may_have_applied"] is True


def test_flush_skips_other_servers_claimed_and_unreadable_records(store):
    fake = FakePushq()
    ev = Events()
    put_record(store, {"task_id": "other"}, base_url="http://elsewhere")
    claimed = put_record(store, {"task_id": "claimed"})
    assert store.try_claim(claimed, "someone-else", 60)
    store.put("deadbeef", json.dumps({"v": 2, "base_url": BASE}).encode())
    store.put("garbage0", b"{")
    with client(fake, store, events=ev) as pq:
        rep = pq.flush()
    assert fake.requests == []
    assert (rep.delivered, rep.remaining, rep.errors) == (0, 4, 2)
    assert len(store.list()) == 4
    assert all(isinstance(e, FallbackRecordError) for e in ev.errors)
    assert {e.key for e in ev.errors} == {"deadbeef", "garbage0"}
    # Only our own claims were released.
    assert _lock_owner(Path(store.path, claimed + ".lock").read_bytes()) == "someone-else"
    assert locks(store) == [claimed + ".lock"]


def test_flush_caps_records_per_pass(store, monkeypatch):
    import pushq._fallback as fb

    monkeypatch.setattr(fb, "MAX_RECORDS_PER_PASS", 2)
    for i in range(5):
        put_record(store, {"task_id": f"t{i}"})
    with client(FakePushq(), store) as pq:
        assert pq.flush().delivered == 2
        assert pq.flush().delivered == 2
        assert pq.flush().delivered == 1


def test_concurrent_flush_in_one_client_sends_each_once(store):
    fake = FakePushq()
    real = fake._create

    def slow(queue, body):
        time.sleep(0.02)
        return real(queue, body)

    fake._create = slow
    for i in range(10):
        put_record(store, {"task_id": f"t{i}"})
    with client(fake, store) as pq:
        reports = []
        threads = [threading.Thread(target=lambda: reports.append(pq.flush())) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert sum(r.delivered for r in reports) == 10
    assert len(fake.posts()) == 10 and store.list() == []


def test_two_clients_share_a_store(store):
    fake = FakePushq()
    for i in range(20):
        put_record(store, {"task_id": f"t{i}"})
    a, b = client(fake, store), client(fake, store)
    reports = []
    threads = [threading.Thread(target=lambda c=c: reports.append(c.flush())) for c in (a, b)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    a.close()
    b.close()
    assert sum(r.delivered for r in reports) == 20 and store.list() == []
    assert len(fake.tasks) == 20 and len(fake.posts()) == 20


# --- background flusher ---


def wait_for(cond, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(0.02)
    return False


def test_background_flusher_recovers_at_startup(store):
    fake = FakePushq()
    put_record(store, {"task_id": "left-over"})
    ev = Events()
    pq = client(fake, store, events=ev, auto_flush=True, poll_interval=0)
    try:
        # The record is deleted before on_delivered runs: wait for both.
        assert wait_for(lambda: store.list() == [] and len(ev.delivered) == 1)
        assert ev.delivered[0][0].task_id == "left-over"
    finally:
        pq.close()


def test_background_flusher_runs_after_deferral_and_stops_on_close(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    ev = Events()
    pq = client(fake, store, events=ev, auto_flush=True, poll_interval=0)
    thread = pq._flusher._thread
    try:
        assert pq.enqueue("q", path="/p").deferred
        fake.down = None
        assert wait_for(lambda: store.list() == [] and len(ev.delivered) == 1, timeout=4)
    finally:
        pq.close()
    assert not thread.is_alive()
    # Closed: nothing sends records any more.
    put_record(store, {"task_id": "after-close"})
    time.sleep(1.2)
    assert len(store.list()) == 1


def test_background_flusher_polls(store):
    fake = FakePushq()
    pq = client(fake, store, auto_flush=True, poll_interval=0.2)
    try:
        time.sleep(0.1)
        put_record(store, {"task_id": "later"})
        assert wait_for(lambda: store.list() == [], timeout=2)
    finally:
        pq.close()


def test_background_flusher_backs_off_while_pushq_fails(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    pq = client(fake, store, retry=None, auto_flush=True, poll_interval=0)
    try:
        pq.enqueue("q", path="/p")
        time.sleep(2.5)  # passes at ~1s and ~3s (1s, then a 2s backoff)
        assert len(fake.posts()) == 2  # the enqueue, then one pass
    finally:
        pq.close()


def test_close_waits_for_in_progress_record(store):
    fake = FakePushq()
    gate = threading.Event()
    started = threading.Event()
    real = fake._create

    def slow(queue, body):
        started.set()
        gate.wait(5)
        return real(queue, body)

    fake._create = slow
    put_record(store, {"task_id": "a"})
    put_record(store, {"task_id": "b"})
    pq = client(fake, store, auto_flush=True, poll_interval=0)
    assert started.wait(5)
    threading.Timer(0.2, gate.set).start()
    pq.close()  # returns once the record in progress is done; no new one starts
    assert len(fake.tasks) == 1 and len(store.list()) == 1
    assert locks(store) == []


def test_schedule():
    s = _Schedule(60)
    assert s.after("done") == 60
    assert s.kick() == 1.0
    assert s.kick() is None  # already backing off
    assert [s.after("deferred") for _ in range(8)] == [2, 4, 8, 16, 32, 60, 60, 60]
    assert s.after("done") == 60 and s.kick() == 1.0
    assert s.after("capped") == 0
    s0 = _Schedule(0)
    assert s0.after("done") is None and s0.after("auth") is None
    assert [s0.after("deferred") for _ in range(8)] == [1, 2, 4, 8, 16, 32, 60, 60]


def test_config_checks(tmp_path):
    class AStore:
        async def put(self, key, data): ...

    with pytest.raises(TypeError, match="AsyncPushq"):
        Pushq(BASE, fallback=FallbackConfig(store=AStore()))
    with pytest.raises(TypeError):
        Pushq(BASE, fallback={"store": DirectoryStore(tmp_path)})
    with pytest.raises(ValueError):
        FallbackConfig(store=DirectoryStore(tmp_path), max_age=-1)
    cfg = FallbackConfig(store=DirectoryStore(tmp_path))
    assert (cfg.max_age, cfg.poll_interval, cfg.dedup_check_after, cfg.auto_flush) == (86400, 60, 3000, True)


# --- AsyncPushq ---


async def test_async_enqueue_and_flush_with_directory_store(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    ev = Events()
    async with aclient(fake, store, events=ev) as pq:
        res = await pq.enqueue("q", path="/p", delay_seconds=10)
        assert res.deferred and await pq.pending_count() == 1
        items = await pq.enqueue_tasks("q", [{"path": "/a"}, {"path": "/b"}])
        assert [i.status for i in items] == ["deferred", "deferred"]
        assert await pq.pending_count() == 3
        fake.down = None
        rep = await pq.flush()
        assert rep.delivered == 3 and await pq.pending_count() == 0
        assert (await pq.enqueue("q", path="/p")).created
    assert len(ev.deferred) == 3 and len(ev.delivered) == 3


class AsyncMemStore:
    """A user-provided async store."""

    def __init__(self):
        self.data, self.locks = {}, {}

    async def put(self, key, data):
        self.data[key] = data

    async def get(self, key):
        return self.data.get(key)

    async def list(self):
        return list(self.data)

    async def delete(self, key):
        self.data.pop(key, None)
        self.locks.pop(key, None)

    async def try_claim(self, key, owner, lease):
        if key in self.locks and not _lock_expired(self.locks[key]):
            return False
        self.locks[key] = _lock_body(owner, lease)
        return True

    async def release(self, key, owner):
        if _lock_owner(self.locks.get(key)) == owner:
            del self.locks[key]


async def test_async_store_and_async_callbacks():
    fake = FakePushq()
    fake.down = refused
    store = AsyncMemStore()
    seen = []

    async def on_delivered(info, task, existed):
        seen.append((info.task_id, existed))

    cfg = FallbackConfig(store=store, auto_flush=False, on_delivered=on_delivered)
    async with AsyncPushq(BASE, client=httpx.AsyncClient(transport=httpx.MockTransport(fake)),
                          retry=TINY, fallback=cfg) as pq:
        res = await pq.enqueue("q", path="/p", task_id="x")
        assert res.deferred and list(store.data)
        fake.down = None
        assert (await pq.flush()).delivered == 1
    assert seen == [("x", False)] and store.data == {} and store.locks == {}


async def test_async_store_failure_raises_original(tmp_path):
    fake = FakePushq()
    fake.down = lambda req: problem(502)
    ev = Events()
    async with aclient(fake, BrokenStore(tmp_path, StoreFull("full")), events=ev) as pq:
        with pytest.raises(PushqError) as e:
            await pq.enqueue("q", path="/p")
    assert e.value.status == 502 and isinstance(ev.errors[0], StoreFull)


async def test_async_background_flusher(store):
    fake = FakePushq()
    fake.down = lambda req: problem(503)
    ev = Events()
    pq = aclient(fake, store, events=ev, auto_flush=True, poll_interval=0)
    assert pq._flusher._task is None  # started lazily, inside a loop
    res = await pq.enqueue("q", path="/p")
    assert res.deferred and pq._flusher._task is not None
    fake.down = None
    # The flusher deletes the record, then calls on_delivered: wait for both.
    for _ in range(200):
        if not store.list() and ev.delivered:
            break
        await asyncio.sleep(0.02)
    assert store.list() == [] and len(ev.delivered) == 1
    task = pq._flusher._task
    await pq.aclose()
    assert task.done()


async def test_async_background_flusher_recovers_on_first_use(store):
    put_record(store, {"task_id": "left-over"})
    async with aclient(FakePushq(), store, auto_flush=True, poll_interval=0):
        for _ in range(200):
            if not store.list():
                break
            await asyncio.sleep(0.02)
        assert store.list() == []


async def test_async_concurrent_flush_sends_each_once(store):
    fake = FakePushq()
    for i in range(10):
        put_record(store, {"task_id": f"t{i}"})
    async with aclient(fake, store) as pq:
        reports = await asyncio.gather(*(pq.flush() for _ in range(3)))
    assert sum(r.delivered for r in reports) == 10 and len(fake.posts()) == 10
