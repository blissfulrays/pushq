"""Sync and async pushq clients on httpx."""
from __future__ import annotations

import asyncio
import base64
import dataclasses
import enum
import inspect
import json
import threading
import time as _time
import uuid
from collections.abc import Mapping
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Dict, Generator, Iterable, List, Optional, Tuple, Union
from urllib.parse import quote

import httpx

from ._errors import PushqError, _error_for
from ._fallback import (
    EnqueueItemResult,
    EnqueueResult,
    FallbackConfig,
    FlushReport,
    _AsyncFlusher,
    _Engine,
    _item_results,
    _now,
    _Op,
    _ThreadFlusher,
    deferrable,
)
from ._models import (
    Attempt,
    BatchResult,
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
    _iso,
    _prune,
)
from ._retry import (
    DEFAULT_RETRY,
    SAFE,
    UNSENT,
    Budget,
    RetryConfig,
    Stats,
    not_sent,
    retry_after,
    retryable_exception,
    retryable_status,
    uuid7,
)


class _Unset(enum.Enum):
    UNSET = "UNSET"


UNSET = _Unset.UNSET
"""Default of ``patch_queue``'s ``rate_limit_override``: leave it unchanged
(``None`` clears it)."""

OverrideArg = Union[RateLimitOverride, Dict[str, Any], None, _Unset]


DEFAULT_BASE_URL = "https://api.pushqueue.dev"
"""The hosted pushq API, used when no base_url is given. Pass your own
server's URL (e.g. "http://localhost:8080") to use a self-hosted pushq."""


def _base(base_url: Optional[str]) -> str:
    return (base_url or "").strip().rstrip("/") or DEFAULT_BASE_URL


def _seg(s: str) -> str:
    """Percent-encode one path segment. Queue names may contain '/' (folders,
    e.g. "user/instagram"), which must travel as %2F."""
    return quote(s, safe="")


def _raise_for(resp: httpx.Response) -> None:
    if resp.is_success:
        return
    raise _error_for(resp)


def _decode(resp: httpx.Response) -> Any:
    _raise_for(resp)
    if resp.status_code == 204 or not resp.content:
        return None
    return resp.json()


def _is(resp: httpx.Response, status: int, code: str) -> bool:
    return resp.status_code == status and _error_for(resp).is_code(code)


def _queue_config_wire(
    rate_limits: Optional[RateLimits],
    retry: Optional[Retry],
    target: Optional[Target],
    dead_letter_queue: Optional[str],
    state: Optional[str] = None,
) -> Dict[str, Any]:
    return _prune(
        state=state,
        rate_limits=rate_limits.to_wire() if rate_limits else None,
        retry=retry.to_wire() if retry else None,
        target=target.to_wire() if target else None,
        dead_letter_queue=dead_letter_queue,
    )


def _patch_wire(
    rate_limits: Optional[RateLimits],
    retry: Optional[Retry],
    target: Optional[Target],
    dead_letter_queue: Optional[str],
    state: Optional[str],
    rate_limit_override: OverrideArg,
) -> Dict[str, Any]:
    wire = _queue_config_wire(rate_limits, retry, target, dead_letter_queue, state)
    if rate_limit_override is UNSET:
        pass
    elif rate_limit_override is None:
        wire["rate_limit_override"] = None  # sent as JSON null: clear it
    elif isinstance(rate_limit_override, RateLimitOverride):
        wire["rate_limit_override"] = rate_limit_override.to_wire()
    elif isinstance(rate_limit_override, Mapping):
        wire["rate_limit_override"] = dict(rate_limit_override)
    else:
        raise TypeError("pushq: rate_limit_override must be a RateLimitOverride, a dict or None")
    return wire


def _jsonable(v: Any) -> Any:
    """Convert a json_body value into plain JSON types.

    Accepts dicts, lists and scalars plus Pydantic models (v2, and v1 or
    ``pydantic.v1``), dataclasses, datetime/date/time, UUID, Decimal and
    Enum, at any depth. Pydantic models are dumped in JSON mode with their
    field aliases, so the receiver gets what ``model.model_dump_json()``
    would produce.
    """
    if v is None or isinstance(v, (str, bool, int, float)):
        return v
    if not isinstance(v, type):
        dump = getattr(v, "model_dump", None)  # Pydantic v2
        if callable(dump):
            return dump(mode="json", by_alias=True)
        if hasattr(v, "__fields__") and callable(getattr(v, "json", None)):  # Pydantic v1
            return json.loads(v.json(by_alias=True))
        if dataclasses.is_dataclass(v):
            return {f.name: _jsonable(getattr(v, f.name)) for f in dataclasses.fields(v)}
    if isinstance(v, Mapping):
        return {_json_key(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set, frozenset)):
        return [_jsonable(x) for x in v]
    if isinstance(v, enum.Enum):
        return _jsonable(v.value)
    if isinstance(v, (datetime, date, time)):
        return v.isoformat()
    if isinstance(v, (uuid.UUID, Decimal)):
        return str(v)
    raise TypeError(
        f"pushq: json_body value of type {type(v).__name__} is not JSON-serializable; "
        "pass a dict, list, Pydantic model or dataclass"
    )


def _json_key(k: Any) -> Any:
    if isinstance(k, enum.Enum):
        k = k.value
    if isinstance(k, (str, int, float, bool)) or k is None:
        return k
    return str(k)


def _task_create_wire(
    *,
    task_id: Optional[str],
    url: Optional[str],
    path: Optional[str],
    method: Optional[str],
    headers: Optional[Dict[str, str]],
    body: Optional[bytes],
    json_body: Any,
    schedule_time: Optional[Union[datetime, str]],
    delay_seconds: Optional[float],
    dispatch_deadline_seconds: Optional[float],
    retry: Optional[Retry],
    create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
    expires_at: Optional[Union[datetime, str]] = None,
    expire_after_seconds: Optional[float] = None,
) -> Dict[str, Any]:
    if body is not None and json_body is not None:
        raise ValueError("pushq: provide body or json_body, not both")
    if url is not None and path is not None:
        raise ValueError("pushq: provide url or path, not both")
    if schedule_time is not None and delay_seconds is not None:
        raise ValueError("pushq: provide schedule_time or delay_seconds, not both")
    if expires_at is not None and expire_after_seconds is not None:
        raise ValueError("pushq: provide expires_at or expire_after_seconds, not both")
    return _prune(
        task_id=task_id,
        url=url,
        path=path,
        method=method,
        headers=headers,
        body_base64=base64.b64encode(body).decode() if body is not None else None,
        json_body=_jsonable(json_body),
        schedule_time=_iso(schedule_time),
        delay_seconds=delay_seconds,
        dispatch_deadline_seconds=dispatch_deadline_seconds,
        retry=retry.to_wire() if retry else None,
        create_queue=_create_queue_wire(create_queue),
        expires_at=_iso(expires_at),
        expire_after_seconds=expire_after_seconds,
    )


def _create_queue_wire(cfg: Union[QueueConfig, Dict[str, Any], None]) -> Optional[Dict[str, Any]]:
    """create_queue on the wire. An empty config is still sent ({}): it means
    "create with server defaults"."""
    if cfg is None:
        return None
    if isinstance(cfg, QueueConfig):
        return cfg.to_wire()
    if isinstance(cfg, Mapping):
        return dict(cfg)
    raise TypeError("pushq: create_queue must be a QueueConfig or a dict")


def _batch_wire(tasks: Iterable[Dict[str, Any]],
                create_queue: Union[QueueConfig, Dict[str, Any], None]) -> Dict[str, Any]:
    tasks = list(tasks)
    if any("create_queue" in t for t in tasks):
        raise ValueError("pushq: pass create_queue to create_tasks, not inside a task")
    wire = [_task_create_wire(
        task_id=t.get("task_id"), url=t.get("url"), path=t.get("path"),
        method=t.get("method"), headers=t.get("headers"), body=t.get("body"),
        json_body=t.get("json_body"), schedule_time=t.get("schedule_time"),
        delay_seconds=t.get("delay_seconds"),
        dispatch_deadline_seconds=t.get("dispatch_deadline_seconds"),
        retry=t.get("retry"), expires_at=t.get("expires_at"),
        expire_after_seconds=t.get("expire_after_seconds"),
    ) for t in tasks]
    return _prune(tasks=wire, create_queue=_create_queue_wire(create_queue))




def _check_retry(retry: Optional[RetryConfig]) -> Optional[RetryConfig]:
    if retry is not None and not isinstance(retry, RetryConfig):
        raise TypeError(
            "pushq: retry must be a RetryConfig or None (a task's delivery retries "
            "are set per queue or with create_task(retry=Retry(...)))"
        )
    return retry


def _fill_task_ids(tasks: List[Dict[str, Any]]) -> None:
    """Give every task without an id a UUIDv7, so a retried create is
    deduplicated by the server instead of enqueuing twice."""
    for t in tasks:
        if not t.get("task_id"):
            t["task_id"] = uuid7()


def _batch_conflicts(results: List[BatchResult], tasks: List[Dict[str, Any]]) -> List[BatchResult]:
    """Results that failed with already_exists on a retried batch whose
    earlier attempt may have created them. Only the first item with a given
    task_id counts: a later duplicate inside the batch is a genuine error."""
    first: Dict[str, int] = {}
    for i, t in enumerate(tasks):
        first.setdefault(t.get("task_id") or "", i)
    return [
        r for r in results
        if r.error is not None and r.error.code == "already_exists"
        and 0 <= r.index < len(tasks) and first.get(tasks[r.index].get("task_id") or "") == r.index
    ]


def _one(op: _Op) -> Generator[_Op, Any, Any]:
    """A generator running one operation and returning its result."""
    return (yield op)


class _Common:
    """Construction and request plumbing shared by Pushq and AsyncPushq."""

    _http: Any

    def _setup(
        self,
        base_url: Optional[str],
        api_key: Optional[str],
        timeout: Union[float, None, _Unset],
        client: Any,
        retry: Optional[RetryConfig],
        factory: Any,
        fallback: Optional[FallbackConfig] = None,
    ) -> None:
        self._retry = _check_retry(retry)
        if fallback is not None and not isinstance(fallback, FallbackConfig):
            raise TypeError("pushq: fallback must be a FallbackConfig or None")
        self._fallback = fallback
        self._engine: Optional[_Engine] = None
        auth = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._kw: Dict[str, Any] = {}
        self._prefix = ""
        if client is None:
            self._http = factory(
                base_url=_base(base_url), headers=auth,
                timeout=30.0 if timeout is UNSET else timeout,
            )
            self._setup_engine()
            return
        # An injected client keeps its own settings, except for what was
        # passed here explicitly, which is applied to every request.
        self._http = client
        if base_url is not None and base_url.strip():
            self._prefix = _base(base_url)
        elif not str(client.base_url).strip():
            self._prefix = DEFAULT_BASE_URL
        if auth:
            self._kw["headers"] = auth
        if timeout is not UNSET:
            self._kw["timeout"] = timeout
        self._setup_engine()

    def _setup_engine(self) -> None:
        # The base URL records are tied to: a record is only sent by a
        # client talking to the same server.
        self._base_url = self._prefix or str(self._http.base_url).rstrip("/") or DEFAULT_BASE_URL
        if self._fallback is not None:
            self._engine = _Engine(self._fallback, self._base_url)

    def _retrying(self, retry: bool) -> bool:
        return retry and self._retry is not None and self._retry.enabled

    def _budget(self, retry: bool) -> Budget:
        return Budget(self._retry if retry else None)


class Pushq(_Common):
    """Synchronous client.

    >>> pq = Pushq(api_key="pq_...")  # hosted API; or Pushq("http://localhost:8080", ...)
    >>> pq.upsert_queue("account-42", rate_limits=RateLimits(max_dispatches_per_second=10))
    >>> pq.create_task("account-42", path="/hooks/send", json_body={"user": 1},  # or a Pydantic model
    ...                delay_seconds=3600, task_id="follow_up_abc",
    ...                retry=Retry(max_attempts=3))

    Requests that fail because of pushq or the network (connection errors,
    timeouts, 5xx, 429) are retried for up to 30 seconds; pass
    ``retry=RetryConfig(...)`` to tune that or ``retry=None`` to turn it off.
    ``timeout`` (default 30s) applies to each attempt. With an injected
    ``client``, its own base URL and timeout are used unless ``base_url`` or
    ``timeout`` is passed here too.
    """

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        *,
        timeout: Union[float, None, _Unset] = UNSET,
        client: Optional[httpx.Client] = None,
        retry: Optional[RetryConfig] = DEFAULT_RETRY,
        fallback: Optional[FallbackConfig] = None,
    ):
        self._setup(base_url, api_key, timeout, client, retry, httpx.Client, fallback)
        self._pass_lock = threading.Lock()
        self._flusher: Optional[_ThreadFlusher] = None
        if self._engine is not None:
            if inspect.iscoroutinefunction(getattr(self._engine.store, "put", None)):
                raise TypeError("pushq: Pushq needs a synchronous store; use AsyncPushq for an async one")
            if self._fallback is not None and self._fallback.auto_flush:
                self._flusher = _ThreadFlusher(self, self._fallback.poll_interval)

    def close(self) -> None:
        """Stop the background flusher (an in-progress record finishes
        first), then close the HTTP client."""
        if self._engine is not None:
            self._engine.closing = True
        if self._flusher is not None:
            self._flusher.stop()
        self._http.close()

    def __enter__(self) -> "Pushq":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _send(
        self, method: str, path: str, *, json: Any = None, params: Any = None,
        kind: str = SAFE, retry: bool = True, stats: Optional[Stats] = None,
    ) -> Tuple[httpx.Response, bool]:
        """Send with retries. Returns the final response (maybe an error
        response) and whether an earlier attempt may have reached the server
        (failed with something other than refused/DNS/429), in which case a
        409/404 can be that attempt's doing. Raises the last transport error
        when giving up on one."""
        budget = self._budget(retry)
        retries = 0
        reached = False  # an earlier, retried attempt may have reached pushq
        stats = stats if stats is not None else Stats()
        while True:
            stats.attempts += 1
            try:
                resp = self._http.request(method, self._prefix + path, json=json, params=params, **self._kw)
            except httpx.TransportError as exc:
                delay = budget.delay(retries, None) if retryable_exception(exc, kind) else None
                if delay is None:
                    raise
                reached = stats.reached = reached or not not_sent(exc)
                retries += 1
                _time.sleep(delay)
                continue
            if resp.is_success or not retryable_status(resp.status_code, kind):
                return resp, reached
            delay = budget.delay(retries, retry_after(resp))
            if delay is None:
                return resp, reached
            reached = stats.reached = reached or resp.status_code != 429
            retries += 1
            _time.sleep(delay)

    def _req(self, method: str, path: str, json: Any = None, params: Any = None, kind: str = SAFE) -> Any:
        resp, _ = self._send(method, path, json=json, params=params, kind=kind)
        return _decode(resp)

    # --- queues ---

    def upsert_queue(
        self,
        name: str,
        *,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
    ) -> Queue:
        """Create or replace queue config. Never changes run state; a signing
        secret is kept unless explicitly set (use "" to clear)."""
        wire = _queue_config_wire(rate_limits, retry, target, dead_letter_queue)
        return Queue.from_wire(self._req("PUT", f"/v1/queues/{_seg(name)}", json=wire))

    def create_queue(
        self,
        name: str,
        *,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
    ) -> Queue:
        """Create a queue; fails with ``already_exists`` if the name is taken
        (use ``upsert_queue`` to create-or-update)."""
        wire = _queue_config_wire(rate_limits, retry, target, dead_letter_queue)
        wire["name"] = name
        resp, reached = self._send("POST", "/v1/queues", json=wire)
        if reached and _is(resp, 409, "already_exists"):
            try:  # an earlier attempt created it
                return self.get_queue(name)
            except (PushqError, httpx.TransportError):
                pass
        return Queue.from_wire(_decode(resp))

    def get_queue(self, name: str) -> Queue:
        return Queue.from_wire(self._req("GET", f"/v1/queues/{_seg(name)}"))

    def patch_queue(
        self,
        name: str,
        *,
        state: Optional[str] = None,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
        rate_limit_override: OverrideArg = UNSET,
    ) -> Queue:
        """Change only the fields given. ``rate_limit_override`` sets a
        temporary rate (``RateLimitOverride``); ``None`` clears it. Changing
        ``rate_limits`` during an override changes only the base rate.
        ``state="running"`` (like ``resume_queue``) also ends a Retry-After
        cooldown."""
        wire = _patch_wire(rate_limits, retry, target, dead_letter_queue, state, rate_limit_override)
        return Queue.from_wire(self._req("PATCH", f"/v1/queues/{_seg(name)}", json=wire))

    def list_queues(
        self,
        *,
        name_prefix: Optional[str] = None,
        state: Optional[str] = None,
        task_counts: bool = False,
        page_size: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> Page:
        """List queues, optionally only those in ``state`` ("running",
        "paused" or "disabled"). ``task_counts=True`` fills each queue's
        ``task_count``."""
        w = self._req("GET", "/v1/queues", params=_prune(
            name_prefix=name_prefix, state=state, task_counts="true" if task_counts else None,
            page_size=page_size, page_token=page_token))
        return Page(
            items=[Queue.from_wire(q) for q in w.get("queues", [])],
            next_page_token=w.get("next_page_token"),
        )

    def count_queues(self, *, name_prefix: Optional[str] = None) -> QueueCounts:
        """How many queues there are in each run state."""
        return QueueCounts.from_wire(
            self._req("GET", "/v1/queues:count", params=_prune(name_prefix=name_prefix)))

    def delete_queue(self, name: str) -> None:
        resp, reached = self._send("DELETE", f"/v1/queues/{_seg(name)}")
        if reached and _is(resp, 404, "not_found"):
            return  # an earlier attempt deleted it
        _decode(resp)

    def pause_queue(self, name: str) -> Queue:
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:pause"))

    def resume_queue(self, name: str) -> Queue:
        """Resume a paused queue; also ends a Retry-After cooldown early."""
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:resume"))

    def purge_queue(self, name: str) -> Queue:
        """Delete every task created up to now (exact watermark). Retried only
        when the request never reached the server."""
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:purge", kind=UNSENT))

    def queue_stats(self, name: str, *, id_prefix: Optional[str] = None) -> QueueStats:
        w = self._req("GET", f"/v1/queues/{_seg(name)}/stats", params=_prune(id_prefix=id_prefix))
        return QueueStats.from_wire(w)

    # --- tasks ---

    def create_task(
        self,
        queue: str,
        *,
        url: Optional[str] = None,
        path: Optional[str] = None,
        method: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        json_body: Any = None,
        schedule_time: Optional[Union[datetime, str]] = None,
        delay_seconds: Optional[float] = None,
        dispatch_deadline_seconds: Optional[float] = None,
        task_id: Optional[str] = None,
        retry: Optional[Retry] = None,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        expires_at: Optional[Union[datetime, str]] = None,
        expire_after_seconds: Optional[float] = None,
        request_retry: bool = True,
    ) -> Task:
        """Enqueue a task. With ``create_queue``, a queue that doesn't exist
        yet is created from that config first; an existing queue is used
        unchanged (the config is ignored).

        ``expires_at`` (or ``expire_after_seconds`` from now): a task that
        hasn't started a delivery by then is never delivered; it goes to the
        dead-letter queue (reason ``expired``) or ends in state ``expired``.
        It must be after the scheduled time.

        Without ``task_id``, the client picks one (a UUIDv7) so that a retried
        request can't enqueue the task twice. ``request_retry=False`` sends
        this call once, without the client's retries (``retry`` is the task's
        delivery retry policy)."""
        wire = _task_create_wire(
            task_id=task_id, url=url, path=path, method=method, headers=headers,
            body=body, json_body=json_body, schedule_time=schedule_time,
            delay_seconds=delay_seconds, dispatch_deadline_seconds=dispatch_deadline_seconds,
            retry=retry, create_queue=create_queue,
            expires_at=expires_at, expire_after_seconds=expire_after_seconds,
        )
        if self._retrying(request_retry):
            _fill_task_ids([wire])
        return self._create_task_wire(queue, wire, request_retry)

    def _create_task_wire(self, queue: str, wire: Dict[str, Any], request_retry: bool,
                          stats: Optional[Stats] = None) -> Task:
        resp, reached = self._send("POST", f"/v1/queues/{_seg(queue)}/tasks", json=wire,
                                    retry=request_retry, stats=stats)
        if reached and _is(resp, 409, "already_exists"):
            try:  # an earlier attempt created it
                return self.get_task(queue, wire["task_id"])
            except (PushqError, httpx.TransportError):
                pass
        return Task.from_wire(_decode(resp))

    def create_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        request_retry: bool = True,
    ) -> List[BatchResult]:
        """Batch enqueue (≤500). Each item is the kwargs of create_task.
        ``create_queue`` works as on create_task, for the whole batch. Tasks
        without a ``task_id`` get one from the client, as on create_task."""
        wire = _batch_wire(tasks, create_queue)
        if self._retrying(request_retry):
            _fill_task_ids(wire["tasks"])
        return self._create_tasks_wire(queue, wire, request_retry)

    def _create_tasks_wire(self, queue: str, wire: Dict[str, Any], request_retry: bool,
                           stats: Optional[Stats] = None) -> List[BatchResult]:
        resp, reached = self._send("POST", f"/v1/queues/{_seg(queue)}/tasks:batch", json=wire,
                                    retry=request_retry, stats=stats)
        results = [BatchResult.from_wire(r) for r in _decode(resp).get("results", [])]
        if reached:
            for r in _batch_conflicts(results, wire["tasks"]):
                try:
                    r.task = self.get_task(queue, wire["tasks"][r.index]["task_id"])
                    r.error = None
                except (PushqError, httpx.TransportError):
                    pass
        return results

    # --- fallback store ---

    def enqueue(
        self,
        queue: str,
        *,
        url: Optional[str] = None,
        path: Optional[str] = None,
        method: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        json_body: Any = None,
        schedule_time: Optional[Union[datetime, str]] = None,
        delay_seconds: Optional[float] = None,
        dispatch_deadline_seconds: Optional[float] = None,
        task_id: Optional[str] = None,
        retry: Optional[Retry] = None,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        expires_at: Optional[Union[datetime, str]] = None,
        expire_after_seconds: Optional[float] = None,
        request_retry: bool = True,
    ) -> EnqueueResult:
        """Like ``create_task``, but when pushq is unreachable or failing
        (connection error, timeout, 5xx, 429, after the client's retries)
        and a fallback store is configured, the task is saved there and sent
        later: the result's ``status`` is then ``"deferred"``. Any other
        error raises, as does a failure to save (the original error, with
        the store's error as its ``__context__``). The task always gets a
        ``task_id`` (a UUIDv7 if none is given), so a replay can't enqueue
        it twice. ``delay_seconds``/``expire_after_seconds`` are stored as
        absolute times counted from the first attempt."""
        wire = _task_create_wire(
            task_id=task_id, url=url, path=path, method=method, headers=headers,
            body=body, json_body=json_body, schedule_time=schedule_time,
            delay_seconds=delay_seconds, dispatch_deadline_seconds=dispatch_deadline_seconds,
            retry=retry, create_queue=create_queue,
            expires_at=expires_at, expire_after_seconds=expire_after_seconds,
        )
        _fill_task_ids([wire])
        first_attempt, stats = _now(), Stats()
        try:
            task = self._create_task_wire(queue, wire, request_retry, stats)
        except (PushqError, httpx.TransportError) as exc:
            if self._engine is None or not deferrable(exc):
                raise
            result: EnqueueResult = self._drive(self._engine.defer(queue, wire, first_attempt, exc, stats))
            self._kick()
            return result
        return EnqueueResult(status="created", task_id=task.id or wire["task_id"], task=task)

    def enqueue_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        request_retry: bool = True,
    ) -> List[EnqueueItemResult]:
        """``create_tasks`` with the fallback store. When the whole request
        fails because pushq is unreachable or failing, every item is saved
        as its own record (with the batch's ``create_queue``) and deferred
        (or, if saving fails, nothing is saved and the error raises). Items
        that fail with ``internal`` are saved and deferred too; other item
        errors come back as ``status="error"``."""
        wire = _batch_wire(tasks, create_queue)
        _fill_task_ids(wire["tasks"])
        first_attempt, stats = _now(), Stats()
        try:
            results = self._create_tasks_wire(queue, wire, request_retry, stats)
        except (PushqError, httpx.TransportError) as exc:
            if self._engine is None or not deferrable(exc):
                raise
            items: List[EnqueueItemResult] = self._drive(
                self._engine.defer_batch(queue, wire, first_attempt, exc, stats))
            self._kick()
            return items
        if self._engine is None:
            return _item_results(wire, results)
        done: List[EnqueueItemResult] = self._drive(
            self._engine.batch_items(queue, wire, first_attempt, results, stats))
        if any(i.status == "deferred" for i in done):
            self._kick()
        return done

    def flush(self) -> FlushReport:
        """Send what the fallback store holds: one pass (up to 500 records).
        It stops early while pushq keeps failing. Safe to call while the
        background flusher runs. Short-lived processes (scripts, jobs,
        serverless functions) should call it before they exit."""
        if self._engine is None:
            return FlushReport()
        with self._pass_lock:
            report: FlushReport = self._drive(self._engine.flush(background=False))[0]
            return report

    def pending_count(self) -> int:
        """How many records the fallback store holds (0 without one)."""
        if self._engine is None:
            return 0
        return len(self._drive(_one(_Op("store", "list"))))

    def _kick(self) -> None:
        if self._flusher is not None:
            self._flusher.kick()

    def _background_pass(self) -> str:
        assert self._engine is not None
        try:
            with self._pass_lock:
                outcome: str = self._drive(self._engine.flush(background=True))[1]
                return outcome
        except Exception as e:  # never let the flusher thread die
            self._drive(_one(self._engine.error(e)))
            return "error"

    def _drive(self, gen: Generator[_Op, Any, Any]) -> Any:
        value: Any = None
        error: Optional[Exception] = None
        while True:
            try:
                op = gen.throw(error) if error is not None else gen.send(value)
            except StopIteration as stop:
                return stop.value
            value, error = None, None
            try:
                value = self._run_op(op)
            except Exception as e:
                error = e

    def _run_op(self, op: _Op) -> Any:
        if op.kind == "store":
            assert self._engine is not None
            return getattr(self._engine.store, op.name)(*op.args)
        if op.kind == "http":
            resp, _ = self._send(op.name, op.args[0], json=op.json, params=op.params, retry=False)
            return resp
        if op.fn is not None:  # a callback: its errors are ignored
            try:
                r = op.fn(*op.args)
                if inspect.iscoroutine(r):
                    r.close()
            except Exception:
                pass
        return None

    def get_task(self, queue: str, task_id: str, *, view: str = "basic") -> Task:
        w = self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}", params={"view": view})
        return Task.from_wire(w)

    def list_tasks(
        self,
        queue: str,
        *,
        state: Optional[str] = None,
        id_prefix: Optional[str] = None,
        view: Optional[str] = None,
        page_size: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> Page:
        w = self._req("GET", f"/v1/queues/{_seg(queue)}/tasks", params=_prune(
            state=state, id_prefix=id_prefix, view=view,
            page_size=page_size, page_token=page_token))
        return Page(
            items=[Task.from_wire(t) for t in w.get("tasks", [])],
            next_page_token=w.get("next_page_token"),
        )

    def delete_task(self, queue: str, task_id: str) -> None:
        resp, reached = self._send("DELETE", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}")
        if reached and _is(resp, 404, "not_found"):
            return  # an earlier attempt deleted it
        _decode(resp)

    def run_task(self, queue: str, task_id: str) -> Task:
        """Force immediate dispatch (bypasses rate limits and PAUSED).
        Retried only when the request never reached the server."""
        return Task.from_wire(self._req(
            "POST", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}:run", kind=UNSENT))

    def list_attempts(self, queue: str, task_id: str) -> List[Attempt]:
        w = self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}/attempts")
        return [Attempt.from_wire(a) for a in w.get("attempts", [])]


class AsyncPushq(_Common):
    """Async twin of Pushq with the same method surface."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        *,
        timeout: Union[float, None, _Unset] = UNSET,
        client: Optional[httpx.AsyncClient] = None,
        retry: Optional[RetryConfig] = DEFAULT_RETRY,
        fallback: Optional[FallbackConfig] = None,
    ):
        self._setup(base_url, api_key, timeout, client, retry, httpx.AsyncClient, fallback)
        self._pass_lock: Optional[asyncio.Lock] = None
        self._pass_lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._store_async = False
        self._flusher: Optional[_AsyncFlusher] = None
        if self._engine is not None:
            self._store_async = inspect.iscoroutinefunction(getattr(self._engine.store, "put", None))
            if self._fallback is not None and self._fallback.auto_flush:
                self._flusher = _AsyncFlusher(self, self._fallback.poll_interval)

    async def aclose(self) -> None:
        """Stop the background flusher (an in-progress record finishes
        first), then close the HTTP client."""
        if self._engine is not None:
            self._engine.closing = True
        if self._flusher is not None:
            await self._flusher.stop()
        await self._http.aclose()

    async def __aenter__(self) -> "AsyncPushq":
        self._start_flusher()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def _send(
        self, method: str, path: str, *, json: Any = None, params: Any = None,
        kind: str = SAFE, retry: bool = True, stats: Optional[Stats] = None,
    ) -> Tuple[httpx.Response, bool]:
        """See ``Pushq._send``. Cancelling the task stops retrying at once."""
        self._start_flusher()
        budget = self._budget(retry)
        retries = 0
        reached = False  # an earlier, retried attempt may have reached pushq
        stats = stats if stats is not None else Stats()
        while True:
            stats.attempts += 1
            try:
                resp = await self._http.request(method, self._prefix + path, json=json, params=params, **self._kw)
            except httpx.TransportError as exc:
                delay = budget.delay(retries, None) if retryable_exception(exc, kind) else None
                if delay is None:
                    raise
                reached = stats.reached = reached or not not_sent(exc)
                retries += 1
                await asyncio.sleep(delay)
                continue
            if resp.is_success or not retryable_status(resp.status_code, kind):
                return resp, reached
            delay = budget.delay(retries, retry_after(resp))
            if delay is None:
                return resp, reached
            reached = stats.reached = reached or resp.status_code != 429
            retries += 1
            await asyncio.sleep(delay)

    async def _req(self, method: str, path: str, json: Any = None, params: Any = None, kind: str = SAFE) -> Any:
        resp, _ = await self._send(method, path, json=json, params=params, kind=kind)
        return _decode(resp)

    async def upsert_queue(
        self,
        name: str,
        *,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
    ) -> Queue:
        wire = _queue_config_wire(rate_limits, retry, target, dead_letter_queue)
        return Queue.from_wire(await self._req("PUT", f"/v1/queues/{_seg(name)}", json=wire))

    async def create_queue(
        self,
        name: str,
        *,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
    ) -> Queue:
        """See ``Pushq.create_queue``."""
        wire = _queue_config_wire(rate_limits, retry, target, dead_letter_queue)
        wire["name"] = name
        resp, reached = await self._send("POST", "/v1/queues", json=wire)
        if reached and _is(resp, 409, "already_exists"):
            try:
                return await self.get_queue(name)
            except (PushqError, httpx.TransportError):
                pass
        return Queue.from_wire(_decode(resp))

    async def get_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("GET", f"/v1/queues/{_seg(name)}"))

    async def patch_queue(
        self,
        name: str,
        *,
        state: Optional[str] = None,
        rate_limits: Optional[RateLimits] = None,
        retry: Optional[Retry] = None,
        target: Optional[Target] = None,
        dead_letter_queue: Optional[str] = None,
        rate_limit_override: OverrideArg = UNSET,
    ) -> Queue:
        """See ``Pushq.patch_queue``."""
        wire = _patch_wire(rate_limits, retry, target, dead_letter_queue, state, rate_limit_override)
        return Queue.from_wire(await self._req("PATCH", f"/v1/queues/{_seg(name)}", json=wire))

    async def list_queues(
        self,
        *,
        name_prefix: Optional[str] = None,
        state: Optional[str] = None,
        task_counts: bool = False,
        page_size: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> Page:
        """See ``Pushq.list_queues``."""
        w = await self._req("GET", "/v1/queues", params=_prune(
            name_prefix=name_prefix, state=state, task_counts="true" if task_counts else None,
            page_size=page_size, page_token=page_token))
        return Page(
            items=[Queue.from_wire(q) for q in w.get("queues", [])],
            next_page_token=w.get("next_page_token"),
        )

    async def count_queues(self, *, name_prefix: Optional[str] = None) -> QueueCounts:
        return QueueCounts.from_wire(
            await self._req("GET", "/v1/queues:count", params=_prune(name_prefix=name_prefix)))

    async def pause_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:pause"))

    async def resume_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:resume"))

    async def purge_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:purge", kind=UNSENT))

    async def delete_queue(self, name: str) -> None:
        resp, reached = await self._send("DELETE", f"/v1/queues/{_seg(name)}")
        if reached and _is(resp, 404, "not_found"):
            return
        _decode(resp)

    async def queue_stats(self, name: str, *, id_prefix: Optional[str] = None) -> QueueStats:
        w = await self._req("GET", f"/v1/queues/{_seg(name)}/stats", params=_prune(id_prefix=id_prefix))
        return QueueStats.from_wire(w)

    async def create_task(
        self,
        queue: str,
        *,
        url: Optional[str] = None,
        path: Optional[str] = None,
        method: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        json_body: Any = None,
        schedule_time: Optional[Union[datetime, str]] = None,
        delay_seconds: Optional[float] = None,
        dispatch_deadline_seconds: Optional[float] = None,
        task_id: Optional[str] = None,
        retry: Optional[Retry] = None,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        expires_at: Optional[Union[datetime, str]] = None,
        expire_after_seconds: Optional[float] = None,
        request_retry: bool = True,
    ) -> Task:
        """See ``Pushq.create_task``."""
        wire = _task_create_wire(
            task_id=task_id, url=url, path=path, method=method, headers=headers,
            body=body, json_body=json_body, schedule_time=schedule_time,
            delay_seconds=delay_seconds, dispatch_deadline_seconds=dispatch_deadline_seconds,
            retry=retry, create_queue=create_queue,
            expires_at=expires_at, expire_after_seconds=expire_after_seconds,
        )
        if self._retrying(request_retry):
            _fill_task_ids([wire])
        return await self._create_task_wire(queue, wire, request_retry)

    async def _create_task_wire(self, queue: str, wire: Dict[str, Any], request_retry: bool,
                                stats: Optional[Stats] = None) -> Task:
        resp, reached = await self._send("POST", f"/v1/queues/{_seg(queue)}/tasks", json=wire,
                                          retry=request_retry, stats=stats)
        if reached and _is(resp, 409, "already_exists"):
            try:
                return await self.get_task(queue, wire["task_id"])
            except (PushqError, httpx.TransportError):
                pass
        return Task.from_wire(_decode(resp))

    async def create_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        request_retry: bool = True,
    ) -> List[BatchResult]:
        """See ``Pushq.create_tasks``."""
        wire = _batch_wire(tasks, create_queue)
        if self._retrying(request_retry):
            _fill_task_ids(wire["tasks"])
        return await self._create_tasks_wire(queue, wire, request_retry)

    async def _create_tasks_wire(self, queue: str, wire: Dict[str, Any], request_retry: bool,
                                 stats: Optional[Stats] = None) -> List[BatchResult]:
        resp, reached = await self._send("POST", f"/v1/queues/{_seg(queue)}/tasks:batch", json=wire,
                                          retry=request_retry, stats=stats)
        results = [BatchResult.from_wire(r) for r in _decode(resp).get("results", [])]
        if reached:
            for r in _batch_conflicts(results, wire["tasks"]):
                try:
                    r.task = await self.get_task(queue, wire["tasks"][r.index]["task_id"])
                    r.error = None
                except (PushqError, httpx.TransportError):
                    pass
        return results

    # --- fallback store ---

    async def enqueue(
        self,
        queue: str,
        *,
        url: Optional[str] = None,
        path: Optional[str] = None,
        method: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        json_body: Any = None,
        schedule_time: Optional[Union[datetime, str]] = None,
        delay_seconds: Optional[float] = None,
        dispatch_deadline_seconds: Optional[float] = None,
        task_id: Optional[str] = None,
        retry: Optional[Retry] = None,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        expires_at: Optional[Union[datetime, str]] = None,
        expire_after_seconds: Optional[float] = None,
        request_retry: bool = True,
    ) -> EnqueueResult:
        """See ``Pushq.enqueue``. Cancelling the call cancels it; nothing is saved."""
        wire = _task_create_wire(
            task_id=task_id, url=url, path=path, method=method, headers=headers,
            body=body, json_body=json_body, schedule_time=schedule_time,
            delay_seconds=delay_seconds, dispatch_deadline_seconds=dispatch_deadline_seconds,
            retry=retry, create_queue=create_queue,
            expires_at=expires_at, expire_after_seconds=expire_after_seconds,
        )
        _fill_task_ids([wire])
        first_attempt, stats = _now(), Stats()
        try:
            task = await self._create_task_wire(queue, wire, request_retry, stats)
        except (PushqError, httpx.TransportError) as exc:
            if self._engine is None or not deferrable(exc):
                raise
            result: EnqueueResult = await self._drive(
                self._engine.defer(queue, wire, first_attempt, exc, stats))
            self._kick()
            return result
        return EnqueueResult(status="created", task_id=task.id or wire["task_id"], task=task)

    async def enqueue_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
        request_retry: bool = True,
    ) -> List[EnqueueItemResult]:
        """See ``Pushq.enqueue_tasks``."""
        wire = _batch_wire(tasks, create_queue)
        _fill_task_ids(wire["tasks"])
        first_attempt, stats = _now(), Stats()
        try:
            results = await self._create_tasks_wire(queue, wire, request_retry, stats)
        except (PushqError, httpx.TransportError) as exc:
            if self._engine is None or not deferrable(exc):
                raise
            items: List[EnqueueItemResult] = await self._drive(
                self._engine.defer_batch(queue, wire, first_attempt, exc, stats))
            self._kick()
            return items
        if self._engine is None:
            return _item_results(wire, results)
        done: List[EnqueueItemResult] = await self._drive(
            self._engine.batch_items(queue, wire, first_attempt, results, stats))
        if any(i.status == "deferred" for i in done):
            self._kick()
        return done

    async def flush(self) -> FlushReport:
        """See ``Pushq.flush``."""
        if self._engine is None:
            return FlushReport()
        self._start_flusher()
        async with self._lock():
            report: FlushReport = (await self._drive(self._engine.flush(background=False)))[0]
            return report

    async def pending_count(self) -> int:
        """How many records the fallback store holds (0 without one)."""
        if self._engine is None:
            return 0
        self._start_flusher()
        return len(await self._drive(_one(_Op("store", "list"))))

    def _start_flusher(self) -> None:
        if self._flusher is not None:
            self._flusher.ensure_started()

    def _kick(self) -> None:
        if self._flusher is not None:
            self._flusher.kick()

    def _lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._pass_lock is None or self._pass_lock_loop is not loop:
            self._pass_lock, self._pass_lock_loop = asyncio.Lock(), loop
        return self._pass_lock

    async def _background_pass(self) -> str:
        assert self._engine is not None
        try:
            async with self._lock():
                outcome: str = (await self._drive(self._engine.flush(background=True)))[1]
                return outcome
        except Exception as e:  # never let the flusher task die
            await self._drive(_one(self._engine.error(e)))
            return "error"

    async def _drive(self, gen: Generator[_Op, Any, Any]) -> Any:
        value: Any = None
        error: Optional[Exception] = None
        while True:
            try:
                op = gen.throw(error) if error is not None else gen.send(value)
            except StopIteration as stop:
                return stop.value
            value, error = None, None
            try:
                value = await self._run_op(op)
            except Exception as e:
                error = e

    async def _run_op(self, op: _Op) -> Any:
        if op.kind == "store":
            assert self._engine is not None
            fn = getattr(self._engine.store, op.name)
            if self._store_async:
                return await fn(*op.args)
            return await asyncio.to_thread(fn, *op.args)
        if op.kind == "http":
            resp, _ = await self._send(op.name, op.args[0], json=op.json, params=op.params, retry=False)
            return resp
        if op.fn is not None:  # a callback: its errors are ignored
            try:
                r = op.fn(*op.args)
                if inspect.isawaitable(r):
                    await r
            except Exception:
                pass
        return None

    async def get_task(self, queue: str, task_id: str, *, view: str = "basic") -> Task:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}", params={"view": view})
        return Task.from_wire(w)

    async def list_tasks(
        self,
        queue: str,
        *,
        state: Optional[str] = None,
        id_prefix: Optional[str] = None,
        view: Optional[str] = None,
        page_size: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> Page:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks", params=_prune(
            state=state, id_prefix=id_prefix, view=view,
            page_size=page_size, page_token=page_token))
        return Page(
            items=[Task.from_wire(t) for t in w.get("tasks", [])],
            next_page_token=w.get("next_page_token"),
        )

    async def delete_task(self, queue: str, task_id: str) -> None:
        resp, reached = await self._send("DELETE", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}")
        if reached and _is(resp, 404, "not_found"):
            return
        _decode(resp)

    async def run_task(self, queue: str, task_id: str) -> Task:
        return Task.from_wire(await self._req(
            "POST", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}:run", kind=UNSENT))

    async def list_attempts(self, queue: str, task_id: str) -> List[Attempt]:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}/attempts")
        return [Attempt.from_wire(a) for a in w.get("attempts", [])]


__all__ = ["Pushq", "AsyncPushq", "PushqError", "UNSET", "RetryConfig"]
