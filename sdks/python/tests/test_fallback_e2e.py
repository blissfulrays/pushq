"""Fallback store end to end: a real pushq server (PUSHQ_BIN) behind a proxy
that fails on demand, with DirectoryStore and (when PUSHQ_S3_ENDPOINT is
set) S3Store."""
import asyncio
import http.server
import json
import os
import secrets
import socket
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from pushq import AsyncPushq, DirectoryStore, FallbackConfig, Pushq, RetryConfig, Target
from pushq._fallback import record_key
from pushq._retry import uuid7

BIN = os.environ.get("PUSHQ_BIN")
S3_ENDPOINT = os.environ.get("PUSHQ_S3_ENDPOINT")
FIXTURES = Path(__file__).resolve().parents[2] / "testdata" / "fallback"
TINY = RetryConfig(max_elapsed=0.1, initial_delay=0.005, max_delay=0.02)

pytestmark = pytest.mark.skipif(not BIN, reason="PUSHQ_BIN not set")


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture(scope="module")
def server():
    port = free_port()
    proc = subprocess.Popen([BIN, "dev", "--listen", f"127.0.0.1:{port}", "--memory"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/healthz").status_code == 200:
                break
        except httpx.TransportError:
            time.sleep(0.1)
    else:
        proc.kill()
        raise RuntimeError("pushq did not start")
    yield url
    proc.terminate()
    proc.wait(5)


class Proxy:
    """In front of pushq. Modes: "down" answers 503; "forward" passes
    everything through; "lost" forwards task creates but answers 502."""

    def __init__(self, upstream):
        proxy = self
        self.mode = "down"

        class Handler(http.server.BaseHTTPRequestHandler):
            def _handle(self):
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else None
                if proxy.mode == "down":
                    return self._reply(503, b'{"code":"unavailable","detail":"down"}')
                headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")}
                resp = httpx.request(self.command, upstream + self.path, headers=headers, content=body)
                if proxy.mode == "lost" and self.command == "POST" and self.path.split("?")[0].endswith("/tasks"):
                    return self._reply(502, b"")
                self._reply(resp.status_code, resp.content, resp.headers.get("content-type"))

            def _reply(self, status, content, ctype="application/json"):
                self.send_response(status)
                if ctype:
                    self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _handle

            def log_message(self, *args):
                pass

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def proxy(server):
    p = Proxy(server)
    yield p
    p.close()


def _s3_store():
    boto3 = pytest.importorskip("boto3")
    from botocore.config import Config

    from pushq.s3 import S3Store

    client = boto3.client("s3", endpoint_url=S3_ENDPOINT, region_name="us-east-1",
                          aws_access_key_id="test", aws_secret_access_key="test",
                          config=Config(s3={"addressing_style": "path"}))
    bucket = f"pushq-py-e2e-{secrets.token_hex(4)}"
    client.create_bucket(Bucket=bucket)
    return S3Store(bucket, client=client)


@pytest.fixture(params=["directory", "s3"])
def store(request, tmp_path):
    if request.param == "directory":
        return DirectoryStore(tmp_path / "fallback")
    if not S3_ENDPOINT:
        pytest.skip("PUSHQ_S3_ENDPOINT not set")
    return _s3_store()


class Events:
    def __init__(self):
        self.delivered = []
        self.lock = threading.Lock()

    def on_delivered(self, info, task, existed):
        with self.lock:
            self.delivered.append((info, task, existed))


def fb_client(base_url, store, events=None, **kw):
    kw.setdefault("auto_flush", False)
    cfg = FallbackConfig(store=store, on_delivered=(events or Events()).on_delivered, **kw)
    return Pushq(base_url, retry=TINY, fallback=cfg)


def queue_ids(url, queue):
    return [t.id for t in Pushq(url).list_tasks(queue).items]


def new_queue(url, name):
    name = f"{name}-{secrets.token_hex(3)}"
    Pushq(url).upsert_queue(name, target=Target(base_url="https://app.example.com"))
    return name


def test_outage_then_delivery(server, proxy, store):
    queue = new_queue(server, "py-fb-outage")
    ev = Events()
    with fb_client(proxy.url, store, ev) as pq:
        res = pq.enqueue(queue, path="/hook", json_body={"n": 1}, delay_seconds=3600)
        assert res.status == "deferred"
        assert store.list() == [record_key(proxy.url, queue, res.task_id)]
        rec = json.loads(store.get(store.list()[0]))
        assert rec["may_have_applied"] is True and "schedule_time" in rec["request"]
        assert queue_ids(server, queue) == []

        proxy.mode = "forward"
        rep = pq.flush()
        assert (rep.delivered, rep.remaining) == (1, 0)
        assert store.list() == []
    assert queue_ids(server, queue) == [res.task_id]
    (info, task, existed), = ev.delivered
    assert existed is False and task.id == res.task_id and task.schedule_time is not None


@pytest.mark.parametrize("dedup_check_after", [0, 3000])
def test_lost_response_then_already_existed(server, proxy, store, dedup_check_after):
    queue = new_queue(server, "py-fb-lost")
    proxy.mode = "lost"
    ev = Events()
    with fb_client(proxy.url, store, ev, dedup_check_after=dedup_check_after) as pq:
        res = pq.enqueue(queue, path="/hook", delay_seconds=3600)
        assert res.status == "deferred"
        (key,) = store.list()
        assert json.loads(store.get(key))["may_have_applied"] is True
        assert queue_ids(server, queue) == [res.task_id]  # it did reach pushq

        proxy.mode = "forward"
        assert pq.flush().delivered == 1
        assert store.list() == []
    (info, task, existed), = ev.delivered
    assert existed is True and task.id == res.task_id
    assert queue_ids(server, queue) == [res.task_id]


def test_two_clients_flush_one_store(server, proxy, store):
    queue = new_queue(server, "py-fb-two")
    ev = Events()
    with fb_client(proxy.url, store, ev) as a:
        ids = [a.enqueue(queue, path=f"/h{i}", delay_seconds=3600).task_id for i in range(8)]
        items = a.enqueue_tasks(queue, [{"path": "/b1", "delay_seconds": 3600},
                                        {"path": "/b2", "delay_seconds": 3600}])
        assert [i.status for i in items] == ["deferred", "deferred"]
        ids += [i.task_id for i in items]
        assert sorted(store.list()) == sorted(record_key(proxy.url, queue, t) for t in ids)
        proxy.mode = "forward"
        with fb_client(proxy.url, store, ev) as b:
            reports = []
            threads = [threading.Thread(target=lambda c=c: reports.append(c.flush())) for c in (a, b)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
    assert sum(r.delivered for r in reports) == 10
    assert store.list() == []
    got = queue_ids(server, queue)
    assert sorted(got) == sorted(ids) and len(got) == 10
    assert sorted(info.task_id for info, _, _ in ev.delivered) == sorted(ids)


def test_cross_language_fixture_record(server, store):
    rec = json.loads((FIXTURES / "record-v1.json").read_bytes())
    task_id = uuid7()
    rec["base_url"] = server
    rec["task_id"] = rec["request"]["task_id"] = task_id
    rec["queue"] = queue = f"emails/welcome-{secrets.token_hex(3)}"
    rec["saved_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    req = rec["request"]
    if datetime.fromisoformat(req["schedule_time"].replace("Z", "+00:00")) < datetime.now(timezone.utc):
        # Keep the test valid after the fixture's dates have passed.
        start = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(hours=1)
        req["schedule_time"] = start.strftime("%Y-%m-%dT%H:%M:%SZ")
        req["expires_at"] = (start + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    store.put(record_key(server, queue, task_id), json.dumps(rec).encode())

    ev = Events()
    with fb_client(server, store, ev) as pq:
        assert pq.pending_count() == 1
        assert pq.flush().delivered == 1
        task = pq.get_task(queue, task_id, view="full")
        q = pq.get_queue(queue)
    assert store.list() == []
    assert task.url.endswith("/hooks/send-welcome")
    assert task.method == "POST" and task.headers.get("X-Source") == "signup"
    assert json.loads(task.body) == {"user_id": 42, "plan": "pro"}
    assert task.schedule_time == datetime.fromisoformat(req["schedule_time"].replace("Z", "+00:00"))
    assert task.expires_at == datetime.fromisoformat(req["expires_at"].replace("Z", "+00:00"))
    assert q.rate_limits.max_dispatches_per_second == 10
    assert q.target_base_url == "https://app.example.com"
    assert ev.delivered[0][2] is False


async def test_async_outage_with_background_flusher(server, proxy, store):
    queue = new_queue(server, "py-fb-async")
    ev = Events()
    cfg = FallbackConfig(store=store, on_delivered=ev.on_delivered, poll_interval=0)
    async with AsyncPushq(proxy.url, retry=TINY, fallback=cfg) as pq:
        res = await pq.enqueue(queue, path="/hook", delay_seconds=3600)
        assert res.status == "deferred" and await pq.pending_count() == 1
        proxy.mode = "forward"
        deadline = time.monotonic() + 10
        while await pq.pending_count() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert await pq.pending_count() == 0
    assert queue_ids(server, queue) == [res.task_id]
    assert len(ev.delivered) == 1
