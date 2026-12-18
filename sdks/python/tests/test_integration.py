"""Integration tests against a real pushq server (gated on PUSHQ_BIN)."""
import http.server
import json
import os
import socket
import subprocess
import threading
import time

import httpx
import pytest

from pushq import (
    AsyncPushq,
    Pushq,
    PushqError,
    QueueConfig,
    RateLimits,
    Retry,
    RetryConfig,
    Target,
    verify_signature,
)

BIN = os.environ.get("PUSHQ_BIN")


def _free_port() -> int:
    # A fixed port collided with other test suites running at the same time.
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


PORT = _free_port()

pytestmark = pytest.mark.skipif(not BIN, reason="PUSHQ_BIN not set")

received = []


class _Receiver(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        received.append({"headers": dict(self.headers.items()), "body": body, "path": self.path})
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def server():
    proc = subprocess.Popen(
        [BIN, "dev", "--listen", f":{PORT}", "--memory"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    receiver = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Receiver)
    thread = threading.Thread(target=receiver.serve_forever, daemon=True)
    thread.start()

    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{PORT}/healthz").status_code == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:
        proc.kill()
        raise RuntimeError("pushq did not start")

    yield {"receiver_url": f"http://127.0.0.1:{receiver.server_address[1]}"}
    proc.terminate()
    receiver.shutdown()


def wait_for(cond, timeout=10.0, what="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return
        time.sleep(0.05)
    raise TimeoutError(f"timed out waiting for {what}")


def test_lifecycle_with_signed_delivery(server):
    secret = "whsec_dGVzdC1zZWNyZXQ="
    pq = Pushq(f"http://127.0.0.1:{PORT}")
    q = pq.upsert_queue(
        "py-e2e",
        rate_limits=RateLimits(max_dispatches_per_second=50),
        retry=Retry(max_attempts=3, min_backoff_seconds=0.05),
        target=Target(base_url=server["receiver_url"], signing_secret=secret),
    )
    assert q.name == "py-e2e" and q.has_signing_secret

    task = pq.create_task("py-e2e", path="/hook", json_body={"n": 42}, task_id="py-task-1")
    assert task.state == "pending"

    wait_for(lambda: len(received) >= 1, what="delivery")
    r = received[0]
    assert verify_signature(secret, r["headers"], r["body"]) == "py-e2e/py-task-1"
    assert json.loads(r["body"]) == {"n": 42}
    assert r["headers"].get("X-Pushq-Queue") == "py-e2e"

    wait_for(lambda: pq.get_task("py-e2e", "py-task-1").state == "succeeded", what="success")
    attempts = pq.list_attempts("py-e2e", "py-task-1")
    assert len(attempts) == 1 and attempts[0].response_status == 200
    assert pq.queue_stats("py-e2e").succeeded == 1


def test_dedup_and_batch(server):
    pq = Pushq(f"http://127.0.0.1:{PORT}")
    pq.upsert_queue("py-dedup", target=Target(base_url=server["receiver_url"]))
    pq.create_task("py-dedup", path="/x", task_id="same", delay_seconds=60)

    with pytest.raises(PushqError) as exc:
        pq.create_task("py-dedup", path="/x", task_id="same")
    assert exc.value.code == "already_exists" and exc.value.status == 409

    results = pq.create_tasks("py-dedup", [
        {"path": "/b", "task_id": "b1", "delay_seconds": 60},
        {"path": "/b", "task_id": "same", "delay_seconds": 60},
    ])
    assert results[0].task is not None and results[0].task.id == "b1"
    assert results[1].error is not None and results[1].error.code == "already_exists"


def test_pause_run_purge(server):
    pq = Pushq(f"http://127.0.0.1:{PORT}")
    pq.upsert_queue("py-ops", target=Target(base_url=server["receiver_url"]))
    pq.pause_queue("py-ops")
    pq.create_task("py-ops", path="/forced", task_id="f1", delay_seconds=3600)

    before = sum(1 for r in received if r["headers"].get("X-Pushq-Queue") == "py-ops")
    pq.run_task("py-ops", "f1")
    wait_for(
        lambda: sum(1 for r in received if r["headers"].get("X-Pushq-Queue") == "py-ops") > before,
        what="forced delivery",
    )

    pq.create_task("py-ops", path="/doomed", delay_seconds=3600)
    pq.purge_queue("py-ops")
    stats = pq.queue_stats("py-ops")
    assert stats.pending + stats.scheduled_future == 0


async def test_async_client(server):
    async with AsyncPushq(f"http://127.0.0.1:{PORT}") as pq:
        await pq.upsert_queue("py-async", target=Target(base_url=server["receiver_url"]))
        task = await pq.create_task("py-async", path="/a", json_body={"async": True})
        assert task.queue == "py-async"
        page = await pq.list_tasks("py-async")
        assert len(page.items) >= 1


def test_create_queue_on_enqueue(server):
    with Pushq(f"http://127.0.0.1:{PORT}") as pq:
        cfg = QueueConfig(
            rate_limits=RateLimits(max_dispatches_per_second=7, max_concurrent_dispatches=2),
            target=Target(base_url=server["receiver_url"]),
        )
        with pytest.raises(PushqError) as e:
            pq.create_task("py-auto", path="/auto")
        assert e.value.code == "not_found"

        pq.create_task("py-auto", path="/auto", json_body={"n": 1}, create_queue=cfg)
        q = pq.get_queue("py-auto")
        assert q.rate_limits.max_dispatches_per_second == 7

        # An existing queue keeps its config.
        pq.create_task("py-auto", path="/auto", create_queue=QueueConfig(
            rate_limits=RateLimits(max_dispatches_per_second=99),
            target=Target(base_url=server["receiver_url"])))
        assert pq.get_queue("py-auto").rate_limits.max_dispatches_per_second == 7

        res = pq.create_tasks("py-auto-batch", [{"path": "/auto"}, {"path": "/auto"}],
                              create_queue={"target": {"base_url": server["receiver_url"]}})
        assert all(r.task is not None for r in res)
        wait_for(lambda: sum(1 for r in received if r["path"] == "/auto") >= 4, what="auto deliveries")


def test_hourly_rate_limit(server):
    pq = Pushq(f"http://127.0.0.1:{PORT}")
    q = pq.upsert_queue("py-hourly", rate_limits=RateLimits(max_dispatches_per_hour=3600))
    assert q.rate_limits.max_dispatches_per_hour == 3600
    assert q.rate_limits.max_dispatches_per_second == 1

    with pytest.raises(PushqError) as e:
        pq.patch_queue("py-hourly", rate_limits=RateLimits(max_dispatches_per_hour=10, max_burst_size=5))
    assert e.value.status == 400

    q = pq.patch_queue("py-hourly", rate_limits=RateLimits(max_dispatches_per_second=4))
    assert q.rate_limits.max_dispatches_per_hour is None
    assert q.rate_limits.max_dispatches_per_second == 4


def test_cooldown_override_and_expiry_fields(server):
    from pushq import RateLimitOverride

    pq = Pushq(f"http://127.0.0.1:{PORT}")
    q = pq.upsert_queue("py-ig/1/dm",
                        rate_limits=RateLimits(max_dispatches_per_hour=500, min_dispatches_per_hour=50,
                                               override_duration_seconds=7200),
                        retry=Retry(max_cooldown_seconds=3600, retry_after_counts_as_attempt=False,
                                    max_retry_after_retries=20),
                        target=Target(base_url=server["receiver_url"]))
    assert q.rate_limits.min_dispatches_per_hour == 50
    assert q.rate_limits.override_duration_seconds == 7200
    assert q.retry.max_cooldown_seconds == 3600
    assert q.retry.retry_after_counts_as_attempt is False
    assert q.retry.max_retry_after_retries == 20
    assert q.cooldown_until is None and q.rate_limit_override is None
    assert q.effective_rate_limits.max_dispatches_per_hour == 500

    q = pq.patch_queue("py-ig/1/dm", rate_limit_override=RateLimitOverride(
        max_dispatches_per_hour=250, expires_in_seconds=21600))
    assert q.rate_limit_override.max_dispatches_per_hour == 250
    assert q.rate_limit_override.source == "api"
    assert q.effective_rate_limits.max_dispatches_per_hour == 250
    q = pq.patch_queue("py-ig/1/dm", rate_limits=RateLimits(max_dispatches_per_hour=800))
    assert q.rate_limits.max_dispatches_per_hour == 800
    assert q.effective_rate_limits.max_dispatches_per_hour == 250
    assert pq.get_queue("py-ig/1/dm").rate_limit_override is not None
    q = pq.patch_queue("py-ig/1/dm", rate_limit_override=None)
    assert q.rate_limit_override is None
    assert q.effective_rate_limits.max_dispatches_per_hour == 800

    pq.pause_queue("py-ig/1/dm")
    t = pq.create_task("py-ig/1/dm", path="/exp", expire_after_seconds=0.3)
    assert t.expires_at is not None
    res = pq.create_tasks("py-ig/1/dm", [{"path": "/exp", "expire_after_seconds": 600},
                                         {"path": "/exp", "expire_after_seconds": -1}])
    assert res[0].task.expires_at is not None
    assert res[1].error.code == "invalid_argument"
    with pytest.raises(PushqError) as e:
        pq.create_task("py-ig/1/dm", path="/exp", expires_at="2020-01-01T00:00:00Z")
    assert e.value.status == 400
    wait_for(lambda: pq.get_task("py-ig/1/dm", t.id).state == "expired", what="expiry")
    assert pq.queue_stats("py-ig/1/dm").expired == 1
    assert [x.id for x in pq.list_tasks("py-ig/1/dm", state="expired").items] == [t.id]


# --- request retries against the real server ---


class _LostResponseProxy(http.server.BaseHTTPRequestHandler):
    """Forwards to pushq. The first task create reaches pushq, but its real
    response is thrown away and the client gets a 502 instead."""

    upstream = ""
    lost = False

    def _forward(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else None
        headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")}
        resp = httpx.request(self.command, self.upstream + self.path, headers=headers, content=body)
        cls = type(self)
        if self.command == "POST" and self.path.endswith("/tasks") and not cls.lost:
            cls.lost = True
            self.send_response(502)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(resp.status_code)
        for k, v in resp.headers.items():
            if k.lower() not in ("content-length", "transfer-encoding", "connection", "content-encoding"):
                self.send_header(k, v)
        self.send_header("Content-Length", str(len(resp.content)))
        self.end_headers()
        self.wfile.write(resp.content)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _forward

    def log_message(self, *args):
        pass


def test_retry_after_lost_response_creates_one_task(server):
    _LostResponseProxy.upstream = f"http://127.0.0.1:{PORT}"
    _LostResponseProxy.lost = False
    proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _LostResponseProxy)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    try:
        direct = Pushq(f"http://127.0.0.1:{PORT}")
        direct.upsert_queue("py-lost", target=Target(base_url=server["receiver_url"]))
        direct.pause_queue("py-lost")

        pq = Pushq(f"http://127.0.0.1:{proxy.server_address[1]}",
                   retry=RetryConfig(initial_delay=0.01, max_delay=0.05))
        task = pq.create_task("py-lost", path="/lost", delay_seconds=3600)
        assert _LostResponseProxy.lost
        assert task.queue == "py-lost" and task.id
        assert [t.id for t in direct.list_tasks("py-lost").items] == [task.id]
    finally:
        proxy.shutdown()


def _pipe(src, dst):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def test_retry_after_connection_refused(server):
    # Nothing listens on the port at first, so connections are refused; the
    # forwarder starts listening on it a moment later.
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    def serve():
        time.sleep(0.3)
        sock.bind(("127.0.0.1", port))
        sock.listen()
        while True:
            try:
                conn, _ = sock.accept()
            except OSError:
                return
            up = socket.create_connection(("127.0.0.1", PORT))
            threading.Thread(target=_pipe, args=(conn, up), daemon=True).start()
            threading.Thread(target=_pipe, args=(up, conn), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()

    class Counting(httpx.HTTPTransport):
        calls = 0

        def handle_request(self, request):
            Counting.calls += 1
            return super().handle_request(request)

    try:
        Pushq(f"http://127.0.0.1:{PORT}").upsert_queue(
            "py-refused", target=Target(base_url=server["receiver_url"]))
        pq = Pushq(f"http://127.0.0.1:{port}", client=httpx.Client(transport=Counting()),
                   retry=RetryConfig(initial_delay=0.05, max_delay=0.1))
        task = pq.create_task("py-refused", path="/r", delay_seconds=3600)
        assert task.queue == "py-refused"
        assert Counting.calls >= 2
        pq.purge_queue("py-refused")  # through the proxy, now accepting
    finally:
        sock.close()
