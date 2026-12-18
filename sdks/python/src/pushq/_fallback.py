"""Fallback store: keep tasks that couldn't be created because pushq was
unreachable or failing, and send them later.

The logic (saving records, one flush pass) is written once as generators
that yield I/O operations (``_Op``); ``Pushq`` runs them directly and
``AsyncPushq`` awaits them, running a synchronous store in a thread.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import threading
import time
import weakref
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Generator, List, Literal, Optional, Protocol, Tuple, Union
from urllib.parse import quote

import httpx

from ._errors import PushqError, _error_for
from ._models import BatchError, BatchResult, Task, _dt
from ._retry import SAFE, Stats, not_sent, retryable_exception

RECORD_VERSION = 1
LEASE_SECONDS = 60.0
MAX_RECORDS_PER_PASS = 500
_TEMP_MAX_AGE = 3600.0


# --- public types ---


class StoreFull(Exception):
    """A store's limits (record count or size) don't allow another record."""


class FallbackRecordError(ValueError):
    """A stored record can't be read (not JSON, or an unsupported version).
    It is left in the store and reported to ``on_error``."""

    def __init__(self, message: str, key: str = ""):
        super().__init__(message)
        self.key = key


class Store(Protocol):
    """Where deferred tasks are kept. Byte-oriented, so a store never depends
    on pushq's types; ``DirectoryStore`` and ``pushq.s3.S3Store`` are built
    in. Every method may raise; ``put`` raises ``StoreFull`` at its limits.
    ``AsyncPushq`` runs these methods in a worker thread."""

    def put(self, key: str, data: bytes) -> None:
        """Create or replace the record ``key``."""

    def get(self, key: str) -> Optional[bytes]:
        """The record ``key``, or None when it doesn't exist."""

    def list(self) -> List[str]:
        """Every record key."""

    def delete(self, key: str) -> None:
        """Delete the record ``key`` and its lock; a missing record is fine."""

    def try_claim(self, key: str, owner: str, lease: float) -> bool:
        """Lock ``key`` for ``lease`` seconds: True if it wasn't locked or the
        lock had expired, False if someone else holds it."""

    def release(self, key: str, owner: str) -> None:
        """Remove the lock on ``key`` if ``owner`` still holds it (best effort)."""


class AsyncStore(Protocol):
    """``Store`` with coroutine methods; ``AsyncPushq`` only."""

    async def put(self, key: str, data: bytes) -> None: ...

    async def get(self, key: str) -> Optional[bytes]: ...

    async def list(self) -> List[str]: ...

    async def delete(self, key: str) -> None: ...

    async def try_claim(self, key: str, owner: str, lease: float) -> bool: ...

    async def release(self, key: str, owner: str) -> None: ...


@dataclass(frozen=True)
class RecordInfo:
    """A stored task, as passed to the fallback callbacks."""

    queue: str
    task_id: str
    saved_at: datetime
    attempts: int
    key: str


@dataclass
class FallbackConfig:
    """Turns on the fallback store: a task that can't be created because
    pushq is unreachable or failing (connection errors, timeouts, 5xx, 429,
    after the client's retries) is saved in ``store`` by ``enqueue`` and sent
    later, instead of raising. Other errors are raised as usual.

    Durations are in seconds. ``max_age`` (24h): records older than this are
    dropped. ``poll_interval`` (60s): how often the background flusher looks
    for records while idle; 0 = only at startup, after a deferral and on
    ``flush()``. ``dedup_check_after`` (50 min): a record whose first create
    may have reached pushq is first looked up (GET) when it is older than
    this, because pushq's task_id dedup may have forgotten it.
    ``auto_flush`` (True): run the background flusher (a daemon thread for
    ``Pushq``; an asyncio task for ``AsyncPushq``, started on first use).

    Callbacks (optional; exceptions they raise are ignored; on AsyncPushq
    they may be coroutine functions): ``on_deferred(info, error)``,
    ``on_delivered(info, task_or_none, already_existed)``,
    ``on_dropped(info, reason, error_or_none)`` with reason ``"expired"``,
    ``"max_age"`` or ``"rejected: <code>"``, and ``on_error(error)`` for
    store and flusher errors.
    """

    store: Union[Store, AsyncStore]
    max_age: float = 24 * 3600.0
    poll_interval: float = 60.0
    dedup_check_after: float = 50 * 60.0
    auto_flush: bool = True
    on_deferred: Optional[Callable[[RecordInfo, Exception], Any]] = None
    on_delivered: Optional[Callable[[RecordInfo, Optional[Task], bool], Any]] = None
    on_dropped: Optional[Callable[[RecordInfo, str, Optional[Exception]], Any]] = None
    on_error: Optional[Callable[[Exception], Any]] = None

    def __post_init__(self) -> None:
        if self.store is None:
            raise ValueError("pushq: FallbackConfig needs a store")
        for name in ("max_age", "poll_interval", "dedup_check_after"):
            if getattr(self, name) < 0:
                raise ValueError(f"pushq: FallbackConfig.{name} must not be negative")


@dataclass
class EnqueueResult:
    """What ``enqueue`` did. ``status`` is ``"created"`` (``task`` is set) or
    ``"deferred"``: saved in the fallback store to be sent later; ``error``
    is the failure that caused it."""

    status: Literal["created", "deferred"]
    task_id: str
    task: Optional[Task] = None
    error: Optional[Exception] = None

    @property
    def created(self) -> bool:
        return self.status == "created"

    @property
    def deferred(self) -> bool:
        return self.status == "deferred"


@dataclass
class EnqueueItemResult:
    """One item of ``enqueue_tasks``. ``status`` is ``"created"`` (``task``
    set), ``"deferred"`` (saved to be sent later; ``deferred_error`` is why)
    or ``"error"`` (``error`` is the item's error from pushq)."""

    index: int
    status: Literal["created", "deferred", "error"]
    task_id: str
    task: Optional[Task] = None
    error: Optional[BatchError] = None
    deferred_error: Optional[Exception] = None


@dataclass
class FlushReport:
    """One pass over the store: records ``delivered`` (created, or found
    already created), ``dropped`` (expired, too old or rejected),
    ``remaining`` in the store, and ``errors`` (store errors, unreadable
    records, 401/403)."""

    delivered: int = 0
    dropped: int = 0
    remaining: int = 0
    errors: int = 0


# --- error classification ---


def deferrable(exc: BaseException) -> bool:
    """A failure of pushq or the network, retryable-class: a transport error
    (including a timeout), 500, 502, 503, 504 or 429."""
    if isinstance(exc, PushqError):
        return exc.status in (429, 500, 502, 503, 504)
    return isinstance(exc, httpx.TransportError) and retryable_exception(exc, SAFE)


def _could_reach(exc: BaseException) -> bool:
    """Whether a failed attempt may have reached pushq (anything but a
    refused connection, a DNS failure or a 429)."""
    if isinstance(exc, PushqError):
        return exc.status != 429
    return not not_sent(exc)


def _short_error(exc: BaseException) -> str:
    """A short description that never includes the request body."""
    if isinstance(exc, PushqError):
        return f"{exc.status} {exc.code}"
    msg = str(exc).splitlines()[0] if str(exc) else ""
    return f"{type(exc).__name__}: {msg}"[:200] if msg else type(exc).__name__


# --- record format v1 ---


def record_key(base_url: str, queue: str, task_id: str) -> str:
    """First 32 hex chars of SHA-256(base_url \\n queue \\n task_id)."""
    return hashlib.sha256(f"{base_url}\n{queue}\n{task_id}".encode("utf-8")).hexdigest()[:32]


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _rfc3339(dt: datetime) -> str:
    """RFC 3339 UTC with millisecond precision."""
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + ".%03dZ" % (dt.microsecond // 1000)


def _parse_time(v: Any) -> Optional[datetime]:
    if not isinstance(v, str) or not v:
        return None
    try:
        dt = _dt(v)
    except ValueError:
        return None
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _absolute_timing(request: Dict[str, Any], first_attempt: datetime) -> Dict[str, Any]:
    """The request with delay_seconds/expire_after_seconds turned into
    schedule_time/expires_at, counted from the first attempt."""
    req = dict(request)
    delay = req.pop("delay_seconds", None)
    if delay is not None:
        req["schedule_time"] = _rfc3339(first_attempt + timedelta(seconds=float(delay)))
    expire = req.pop("expire_after_seconds", None)
    if expire is not None:
        req["expires_at"] = _rfc3339(first_attempt + timedelta(seconds=float(expire)))
    return req


class _Record:
    """A record (v1), kept as its JSON object so unknown fields survive."""

    def __init__(self, raw: Dict[str, Any]):
        self.raw = raw

    @classmethod
    def new(
        cls, *, base_url: str, queue: str, request: Dict[str, Any], saved_at: datetime,
        may_have_applied: bool, attempts: int, last_error: str,
    ) -> "_Record":
        return cls({
            "v": RECORD_VERSION,
            "base_url": base_url,
            "queue": queue,
            "task_id": request["task_id"],
            "request": request,
            "saved_at": _rfc3339(saved_at),
            "may_have_applied": may_have_applied,
            "attempts": attempts,
            "last_error": last_error,
        })

    @classmethod
    def parse(cls, data: bytes, key: str = "") -> "_Record":
        try:
            raw = json.loads(bytes(data).decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as e:
            raise FallbackRecordError(f"pushq: fallback record {key} is not valid JSON", key) from e
        if not isinstance(raw, dict):
            raise FallbackRecordError(f"pushq: fallback record {key} is not a JSON object", key)
        v = raw.get("v")
        if type(v) is not int or v != RECORD_VERSION:
            raise FallbackRecordError(f"pushq: fallback record {key} has unsupported version {v!r}", key)
        ok = (
            isinstance(raw.get("base_url"), str) and isinstance(raw.get("queue"), str)
            and isinstance(raw.get("task_id"), str) and isinstance(raw.get("request"), dict)
            and _parse_time(raw.get("saved_at")) is not None
            and isinstance(raw.get("may_have_applied", False), bool)
            and type(raw.get("attempts", 0)) is int
        )
        if not ok:
            raise FallbackRecordError(f"pushq: fallback record {key} is malformed", key)
        return cls(raw)

    def to_bytes(self) -> bytes:
        return json.dumps(self.raw, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    @property
    def key(self) -> str:
        return record_key(self.base_url, self.queue, self.task_id)

    @property
    def base_url(self) -> str:
        return str(self.raw["base_url"])

    @property
    def queue(self) -> str:
        return str(self.raw["queue"])

    @property
    def task_id(self) -> str:
        return str(self.raw["task_id"])

    @property
    def request(self) -> Dict[str, Any]:
        r: Dict[str, Any] = self.raw["request"]
        return r

    @property
    def saved_at(self) -> datetime:
        t = _parse_time(self.raw["saved_at"])
        assert t is not None
        return t

    @property
    def expires_at(self) -> Optional[datetime]:
        return _parse_time(self.request.get("expires_at"))

    @property
    def may_have_applied(self) -> bool:
        return bool(self.raw.get("may_have_applied", False))

    @property
    def attempts(self) -> int:
        return int(self.raw.get("attempts", 0))

    def info(self, key: str) -> RecordInfo:
        return RecordInfo(queue=self.queue, task_id=self.task_id, saved_at=self.saved_at,
                          attempts=self.attempts, key=key)


# --- locks (shared by the built-in stores) ---


def _lock_body(owner: str, lease: float) -> bytes:
    expires = _now() + timedelta(seconds=lease)
    return json.dumps({"owner": owner, "expires_at": _rfc3339(expires)}).encode("utf-8")


def _lock_fields(data: Optional[bytes]) -> Tuple[Optional[str], Optional[datetime]]:
    try:
        raw = json.loads(bytes(data or b"").decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None, None
    if not isinstance(raw, dict):
        return None, None
    owner = raw.get("owner")
    return (owner if isinstance(owner, str) else None), _parse_time(raw.get("expires_at"))


def _lock_expired(data: Optional[bytes], modified: Optional[datetime] = None) -> bool:
    """Whether a lock has expired. An unreadable lock (e.g. a crashed
    writer's) expires one lease after it was last modified, so it can't
    block a record forever."""
    _, expires = _lock_fields(data)
    if expires is not None:
        return expires <= _now()
    if modified is None:
        return True
    if modified.tzinfo is None:
        modified = modified.replace(tzinfo=timezone.utc)
    return modified + timedelta(seconds=LEASE_SECONDS) <= _now()


def _lock_owner(data: Optional[bytes]) -> Optional[str]:
    return _lock_fields(data)[0]


# --- DirectoryStore ---

_KEY_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


def _check_key(key: str) -> str:
    if not isinstance(key, str) or not _KEY_RE.match(key):
        raise ValueError(f"pushq: invalid store key {key!r}")
    return key


class DirectoryStore:
    """A store in a local directory: one ``<key>.json`` file per record,
    written atomically (temp file, fsync, rename), and ``<key>.lock`` files
    for claims. The directory is created with mode 0700 and files with 0600.

    ``put`` raises ``StoreFull`` for a new record when the directory already
    holds ``max_records`` records or the new record would take it past
    ``max_bytes``; replacing an existing record is always allowed.

    Several processes on one machine can share the directory. Don't use it
    where the disk doesn't outlive the process (serverless, ephemeral
    containers): use ``pushq.s3.S3Store`` or your own store there.
    """

    def __init__(
        self,
        path: Union[str, "os.PathLike[str]"],
        *,
        max_records: int = 10_000,
        max_bytes: int = 100 * 1024 * 1024,
    ):
        self.path = os.fspath(path)
        self.max_records = max_records
        self.max_bytes = max_bytes
        if not os.path.isdir(self.path):
            os.makedirs(self.path, mode=0o700, exist_ok=True)
            if os.name != "nt":
                os.chmod(self.path, 0o700)

    def _file(self, key: str, ext: str) -> str:
        return os.path.join(self.path, _check_key(key) + ext)

    def _tmp(self, key: str) -> str:
        return os.path.join(self.path, f".{key}.{secrets.token_hex(6)}.tmp")

    def put(self, key: str, data: bytes) -> None:
        target = self._file(key, ".json")
        if not os.path.exists(target):
            self._check_limits(len(data))
        tmp = self._tmp(key)
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, target)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        self._sync_dir()

    def _sync_dir(self) -> None:
        if os.name == "nt":
            return
        try:
            fd = os.open(self.path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _check_limits(self, size: int) -> None:
        count = total = 0
        with os.scandir(self.path) as it:
            for e in it:
                if e.name.endswith(".json") and not e.name.startswith("."):
                    count += 1
                    try:
                        total += e.stat().st_size
                    except OSError:
                        pass
        if count >= self.max_records:
            raise StoreFull(f"pushq: fallback store is full ({count} records, max_records={self.max_records})")
        if total + size > self.max_bytes:
            raise StoreFull(f"pushq: fallback store is full ({total} bytes, max_bytes={self.max_bytes})")

    def get(self, key: str) -> Optional[bytes]:
        try:
            with open(self._file(key, ".json"), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def list(self) -> List[str]:
        keys: List[str] = []
        now = time.time()
        with os.scandir(self.path) as it:
            for e in it:
                name = e.name
                if name.startswith("."):
                    if name.endswith(".tmp"):  # left behind by a crash: clean up when old
                        try:
                            if now - e.stat().st_mtime > _TEMP_MAX_AGE:
                                os.unlink(e.path)
                        except OSError:
                            pass
                    continue
                if name.endswith(".json") and _KEY_RE.match(name[:-5]):
                    keys.append(name[:-5])
        return keys

    def delete(self, key: str) -> None:
        for ext in (".json", ".lock"):
            try:
                os.unlink(self._file(key, ext))
            except FileNotFoundError:
                pass

    def try_claim(self, key: str, owner: str, lease: float) -> bool:
        lock = self._file(key, ".lock")
        body = _lock_body(owner, lease)
        for attempt in range(2):
            if self._create_new(key, lock, body):
                return True
            if attempt:
                return False  # lost the race for an expired lock
            current = self._read(lock)
            if current is not None and not _lock_expired(current, self._mtime(lock)):
                return False
            try:
                os.unlink(lock)  # expired (or just released): take it over
            except FileNotFoundError:
                pass
        return False

    def _create_new(self, key: str, lock: str, body: bytes) -> bool:
        """Create ``lock`` with ``body`` only if it doesn't exist. The body
        is written to a temp file first and hard-linked into place, so
        nobody ever sees an empty lock."""
        tmp = self._tmp(key)
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(body)
            try:
                os.link(tmp, lock)
                return True
            except FileExistsError:
                return False
            except OSError:
                pass  # no hard links on this file system: create-new directly
            try:
                fd2 = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
            except FileExistsError:
                return False
            with os.fdopen(fd2, "wb") as f:
                f.write(body)
            return True
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass

    @staticmethod
    def _mtime(path: str) -> Optional[datetime]:
        try:
            return datetime.fromtimestamp(os.stat(path).st_mtime, timezone.utc)
        except OSError:
            return None

    @staticmethod
    def _read(path: str) -> Optional[bytes]:
        try:
            with open(path, "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def release(self, key: str, owner: str) -> None:
        lock = self._file(key, ".lock")
        try:
            if _lock_owner(self._read(lock)) == owner:
                os.unlink(lock)
        except OSError:
            pass


# --- the engine: generators of I/O operations ---


@dataclass
class _Op:
    """One I/O step: ``store`` (a store method), ``http`` (one request, no
    retries; returns the response) or ``call`` (a user callback; its errors
    are ignored)."""

    kind: str
    name: str = ""
    args: Tuple[Any, ...] = ()
    fn: Optional[Callable[..., Any]] = None
    json: Any = None
    params: Any = None


_Gen = Generator[_Op, Any, Any]


def _seg(s: str) -> str:
    return quote(s, safe="")


def _unparseable(resp: httpx.Response) -> PushqError:
    return PushqError(resp.status_code, "internal", "pushq: unparseable response")


def _task_or_none(resp: httpx.Response) -> Optional[Task]:
    try:
        return Task.from_wire(resp.json())
    except Exception:
        return None


class _Engine:
    """Fallback logic shared by Pushq and AsyncPushq."""

    def __init__(self, cfg: FallbackConfig, base_url: str):
        self.cfg = cfg
        self.store = cfg.store
        self.base_url = base_url
        self.owner = secrets.token_hex(8)
        self.closing = False

    def _call(self, fn: Optional[Callable[..., Any]], *args: Any) -> _Op:
        return _Op("call", fn=fn, args=args)

    def error(self, exc: Exception) -> _Op:
        return self._call(self.cfg.on_error, exc)

    # --- saving ---

    def _new_record(self, queue: str, request: Dict[str, Any], first_attempt: datetime,
                    may_have_applied: bool, attempts: int, exc: BaseException) -> _Record:
        return _Record.new(
            base_url=self.base_url, queue=queue, request=_absolute_timing(request, first_attempt),
            saved_at=_now(), may_have_applied=may_have_applied, attempts=max(attempts, 1),
            last_error=_short_error(exc),
        )

    def defer(self, queue: str, wire: Dict[str, Any], first_attempt: datetime,
              exc: Exception, stats: Stats) -> _Gen:
        """Save one failed create; returns the EnqueueResult, or re-raises
        ``exc`` when the store fails."""
        rec = self._new_record(queue, wire, first_attempt, stats.reached or _could_reach(exc),
                               stats.attempts, exc)
        key = rec.key
        try:
            yield _Op("store", "put", (key, rec.to_bytes()))
        except Exception as store_err:
            yield self.error(store_err)
            raise exc  # the original error; the store's is its __context__
        yield self._call(self.cfg.on_deferred, rec.info(key), exc)
        return EnqueueResult(status="deferred", task_id=rec.task_id, error=exc)

    def defer_batch(self, queue: str, wire: Dict[str, Any], first_attempt: datetime,
                    exc: Exception, stats: Stats) -> _Gen:
        """Save every item of a batch whose request failed: all or none."""
        may = stats.reached or _could_reach(exc)
        records = [self._new_record(queue, self._item_request(wire, t), first_attempt, may, stats.attempts, exc)
                   for t in wire["tasks"]]
        saved: List[str] = []
        for rec in records:
            try:
                yield _Op("store", "put", (rec.key, rec.to_bytes()))
            except Exception as store_err:
                for key in saved:  # undo, so the error means "nothing was saved"
                    try:
                        yield _Op("store", "delete", (key,))
                    except Exception:
                        pass
                yield self.error(store_err)
                raise exc
            saved.append(rec.key)
        out: List[EnqueueItemResult] = []
        for i, rec in enumerate(records):
            yield self._call(self.cfg.on_deferred, rec.info(rec.key), exc)
            out.append(EnqueueItemResult(index=i, status="deferred", task_id=rec.task_id, deferred_error=exc))
        return out

    @staticmethod
    def _item_request(wire: Dict[str, Any], task: Dict[str, Any]) -> Dict[str, Any]:
        req = dict(task)
        if "create_queue" in wire:
            req["create_queue"] = wire["create_queue"]
        return req

    def batch_items(self, queue: str, wire: Dict[str, Any], first_attempt: datetime,
                    results: List[BatchResult], stats: Stats) -> _Gen:
        """Per-item results of a batch that got a response: items that
        failed with ``internal`` are saved and deferred."""
        out = _item_results(wire, results)
        for item in out:
            if item.status != "error" or item.error is None or item.error.code != "internal":
                continue
            err = PushqError(500, item.error.code, item.error.detail)
            rec = self._new_record(queue, self._item_request(wire, wire["tasks"][item.index]),
                                   first_attempt, True, stats.attempts, err)
            try:
                yield _Op("store", "put", (rec.key, rec.to_bytes()))
            except Exception as store_err:
                yield self.error(store_err)
                continue  # stays an "error" item
            item.status, item.error, item.deferred_error = "deferred", None, err
            yield self._call(self.cfg.on_deferred, rec.info(rec.key), err)
        return out

    # --- flushing ---

    def flush(self, background: bool) -> _Gen:
        """One pass over the store; returns (FlushReport, outcome) where
        outcome is "done", "deferred" (stopped: pushq is failing), "auth"
        (stopped on 401/403), "capped", "closing" or "error"."""
        report = FlushReport()
        try:
            keys = list((yield _Op("store", "list")))
        except Exception as e:
            report.errors += 1
            yield self.error(e)
            return report, "error"
        outcome = "done"
        for n, key in enumerate(keys):
            if background and self.closing:
                outcome = "closing"
                break
            if n >= MAX_RECORDS_PER_PASS:
                outcome = "capped"
                break
            try:
                claimed = yield _Op("store", "try_claim", (key, self.owner, LEASE_SECONDS))
            except Exception as e:
                report.errors += 1
                yield self.error(e)
                outcome = "error"
                break
            if not claimed:
                continue
            step, deleted = "next", False
            try:
                step, deleted = yield from self._flush_one(key, report)
            except Exception as e:
                report.errors += 1
                yield self.error(e)
                step = "error"
            if not deleted:
                try:
                    yield _Op("store", "release", (key, self.owner))
                except Exception:
                    pass
            if step != "next":
                outcome = step
                break
        report.remaining = max(0, len(keys) - report.delivered - report.dropped)
        return report, outcome

    def _flush_one(self, key: str, report: FlushReport) -> _Gen:
        """Returns (step, deleted): step "next" to go on, or why to stop."""
        data = yield _Op("store", "get", (key,))
        if data is None:
            return "next", False
        try:
            rec = _Record.parse(data, key)
        except FallbackRecordError as e:
            report.errors += 1
            yield self.error(e)
            return "next", False
        if rec.base_url != self.base_url:
            return "next", False  # another server's record
        info = rec.info(key)
        now = _now()
        expires = rec.expires_at
        if expires is not None and expires <= now:
            return (yield from self._drop(key, info, "expired", None, report))
        age = (now - rec.saved_at).total_seconds()
        if age > self.cfg.max_age:
            return (yield from self._drop(key, info, "max_age", None, report))

        tasks = f"/v1/queues/{_seg(rec.queue)}/tasks"
        one = f"{tasks}/{_seg(rec.task_id)}"
        if rec.may_have_applied and age > self.cfg.dedup_check_after:
            try:
                resp = yield _Op("http", "GET", (one,), params={"view": "basic"})
            except httpx.TransportError as e:
                return (yield from self._failed(key, rec, info, e, False, report))
            if resp.status_code == 200:
                found = _task_or_none(resp)
                if found is None:
                    return (yield from self._failed(key, rec, info, _unparseable(resp), False, report))
                return (yield from self._delivered(key, info, found, True, report))
            if resp.status_code != 404:
                return (yield from self._failed(key, rec, info, _error_for(resp), False, report))

        try:
            resp = yield _Op("http", "POST", (tasks,), json=rec.request)
        except httpx.TransportError as e:
            return (yield from self._failed(key, rec, info, e, not not_sent(e), report))
        if resp.is_success:
            created = _task_or_none(resp)
            if created is None:  # keep it: a resend finds the task (409)
                return (yield from self._failed(key, rec, info, _unparseable(resp), True, report))
            return (yield from self._delivered(key, info, created, False, report))
        err = _error_for(resp)
        if resp.status_code == 409 and err.is_code("already_exists"):
            task: Optional[Task] = None
            try:
                got = yield _Op("http", "GET", (one,), params={"view": "basic"})
                if got.status_code == 200:
                    task = _task_or_none(got)
            except httpx.TransportError:
                pass
            return (yield from self._delivered(key, info, task, True, report))
        return (yield from self._failed(key, rec, info, err, resp.status_code != 429, report))

    def _delivered(self, key: str, info: RecordInfo, task: Optional[Task], existed: bool,
                   report: FlushReport) -> _Gen:
        yield _Op("store", "delete", (key,))
        report.delivered += 1
        yield self._call(self.cfg.on_delivered, info, task, existed)
        return "next", True

    def _drop(self, key: str, info: RecordInfo, reason: str, err: Optional[Exception],
              report: FlushReport) -> _Gen:
        yield _Op("store", "delete", (key,))
        report.dropped += 1
        yield self._call(self.cfg.on_dropped, info, reason, err)
        return "next", True

    def _failed(self, key: str, rec: _Record, info: RecordInfo, err: Exception, reached: bool,
                report: FlushReport) -> _Gen:
        if isinstance(err, PushqError) and err.status in (401, 403):
            report.errors += 1
            yield self.error(err)  # a config problem: keep the record
            return "auth", False
        if isinstance(err, PushqError) and 400 <= err.status < 500 and err.status != 429:
            return (yield from self._drop(key, info, f"rejected: {err.code}", err, report))
        # pushq is failing (or failed in an unknown way): keep the record
        # and stop the pass.
        rec.raw["attempts"] = rec.attempts + 1
        rec.raw["last_error"] = _short_error(err)
        rec.raw["may_have_applied"] = rec.may_have_applied or reached
        try:
            yield _Op("store", "put", (key, rec.to_bytes()))
        except Exception as e:
            report.errors += 1
            yield self.error(e)
        if deferrable(err):
            return "deferred", False
        report.errors += 1
        yield self.error(err)
        return "error", False


def _item_results(wire: Dict[str, Any], results: List[BatchResult]) -> List[EnqueueItemResult]:
    out: List[EnqueueItemResult] = []
    for r in results:
        tid = ""
        if 0 <= r.index < len(wire["tasks"]):
            tid = str(wire["tasks"][r.index].get("task_id") or "")
        if r.task is not None and r.error is None:
            out.append(EnqueueItemResult(index=r.index, status="created", task_id=r.task.id or tid, task=r.task))
        else:
            out.append(EnqueueItemResult(index=r.index, status="error", task_id=tid,
                                         error=r.error or BatchError(code="internal", detail="")))
    return out


# --- background flusher scheduling ---


class _Schedule:
    """When the next background pass runs. After a deferral: ~1s; while
    passes keep stopping because pushq fails: 1s, 2s, 4s… up to
    poll_interval (60s when poll_interval is 0); otherwise every
    poll_interval (never when it's 0)."""

    def __init__(self, poll_interval: float):
        self.poll = poll_interval
        self.cap = poll_interval if poll_interval > 0 else 60.0
        self.backoff: Optional[float] = None

    def kick(self) -> Optional[float]:
        if self.backoff is not None:
            return None  # already retrying on a backoff
        self.backoff = 1.0
        return 1.0

    def after(self, outcome: str) -> Optional[float]:
        if outcome == "deferred":
            self.backoff = 1.0 if self.backoff is None else min(self.backoff * 2, self.cap)
            return self.backoff
        self.backoff = None
        if outcome == "capped":
            return 0.0
        return self.poll if self.poll > 0 else None


def _earliest(a: Optional[float], b: Optional[float]) -> Optional[float]:
    if a is None:
        return b
    if b is None:
        return a
    return min(a, b)


class _ThreadFlusher:
    """The sync client's background flusher: a daemon thread. It holds the
    client weakly, so it never keeps it (or the process) alive."""

    def __init__(self, client: Any, poll_interval: float):
        self._ref = weakref.ref(client)
        self._cond = threading.Condition()
        self._sched = _Schedule(poll_interval)
        self._due: Optional[float] = time.monotonic()  # startup recovery
        self._stopped = False
        self._thread = threading.Thread(target=self._run, name="pushq-fallback-flusher", daemon=True)
        self._thread.start()
        weakref.finalize(client, self._stop_nowait)

    def kick(self) -> None:
        with self._cond:
            d = self._sched.kick()
            if d is not None:
                self._due = _earliest(self._due, time.monotonic() + d)
                self._cond.notify_all()

    def _stop_nowait(self) -> None:
        with self._cond:
            self._stopped = True
            self._cond.notify_all()

    def stop(self) -> None:
        self._stop_nowait()
        if threading.current_thread() is not self._thread:
            self._thread.join()  # lets an in-progress record finish

    def _run(self) -> None:
        while True:
            with self._cond:
                while not self._stopped:
                    if self._due is None:
                        self._cond.wait()
                        continue
                    left = self._due - time.monotonic()
                    if left <= 0:
                        break
                    self._cond.wait(left)
                if self._stopped:
                    return
                self._due = None
            client = self._ref()
            if client is None:
                return
            outcome = client._background_pass()
            del client
            with self._cond:
                d = self._sched.after(outcome)
                if d is not None:
                    self._due = _earliest(self._due, time.monotonic() + d)


class _AsyncFlusher:
    """AsyncPushq's background flusher: an asyncio task, started on first
    use inside a running loop. It holds the client weakly."""

    def __init__(self, client: Any, poll_interval: float):
        self._ref = weakref.ref(client)
        self._sched = _Schedule(poll_interval)
        self._due: Optional[float] = time.monotonic()  # startup recovery
        self._stopped = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._event: Optional[asyncio.Event] = None
        self._task: Optional["asyncio.Task[None]"] = None

    def ensure_started(self) -> None:
        if self._stopped:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._task is not None and self._loop is loop and not self._task.done():
            return
        self._loop = loop
        self._event = asyncio.Event()
        self._task = loop.create_task(self._run())

    def kick(self) -> None:
        d = self._sched.kick()
        if d is not None:
            self._due = _earliest(self._due, time.monotonic() + d)
            if self._event is not None:
                self._event.set()

    async def stop(self) -> None:
        self._stopped = True
        if self._event is not None:
            self._event.set()
        task = self._task
        if task is None or task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover
            return
        if loop is self._loop and task is not asyncio.current_task():
            await asyncio.wait({task})  # lets an in-progress record finish

    async def _run(self) -> None:
        event = self._event
        assert event is not None
        while not self._stopped:
            due = self._due
            if due is None:
                await event.wait()
            else:
                left = due - time.monotonic()
                if left > 0:
                    try:
                        await asyncio.wait_for(event.wait(), left)
                    except asyncio.TimeoutError:
                        pass
            event.clear()
            if self._stopped:
                return
            if self._due is None or time.monotonic() < self._due:
                continue
            self._due = None
            client = self._ref()
            if client is None:
                return
            outcome = await client._background_pass()
            del client
            d = self._sched.after(outcome)
            if d is not None:
                self._due = _earliest(self._due, time.monotonic() + d)
