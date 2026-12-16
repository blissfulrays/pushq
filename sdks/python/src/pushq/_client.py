"""Sync and async pushq clients on httpx."""
from __future__ import annotations

import base64
import dataclasses
import enum
import json
import uuid
from collections.abc import Mapping
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Union
from urllib.parse import quote

import httpx

from ._models import (
    Attempt,
    BatchResult,
    Page,
    Queue,
    QueueConfig,
    QueueStats,
    RateLimitOverride,
    RateLimits,
    Retry,
    Target,
    Task,
    _iso,
    _prune,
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


class PushqError(Exception):
    """Raised for any non-2xx API response (RFC 9457 problem+json)."""

    def __init__(self, status: int, code: str, detail: str):
        super().__init__(f"pushq: {code} ({status}): {detail}")
        self.status = status
        self.code = code
        self.detail = detail


def _raise_for(resp: httpx.Response) -> None:
    if resp.is_success:
        return
    code, detail = "internal", resp.text[:200]
    try:
        body = resp.json()
        code = body.get("code", code)
        detail = body.get("detail") or body.get("title") or detail
    except Exception:
        pass
    raise PushqError(resp.status_code, code, detail)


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


class Pushq:
    """Synchronous client.

    >>> pq = Pushq(api_key="pq_...")  # hosted API; or Pushq("http://localhost:8080", ...)
    >>> pq.upsert_queue("account-42", rate_limits=RateLimits(max_dispatches_per_second=10))
    >>> pq.create_task("account-42", path="/hooks/send", json_body={"user": 1},  # or a Pydantic model
    ...                delay_seconds=3600, task_id="follow_up_abc",
    ...                retry=Retry(max_attempts=3))
    """

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        *,
        timeout: float = 30.0,
        client: Optional[httpx.Client] = None,
    ):
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._http = client or httpx.Client(
            base_url=_base(base_url), headers=headers, timeout=timeout
        )

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> "Pushq":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _req(self, method: str, path: str, json: Any = None, params: Any = None) -> Any:
        resp = self._http.request(method, path, json=json, params=params)
        _raise_for(resp)
        if resp.status_code == 204 or not resp.content:
            return None
        return resp.json()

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

    def create_queue(self, name: str, **kwargs: Any) -> Queue:
        wire = _queue_config_wire(
            kwargs.get("rate_limits"), kwargs.get("retry"), kwargs.get("target"),
            kwargs.get("dead_letter_queue"),
        )
        wire["name"] = name
        return Queue.from_wire(self._req("POST", "/v1/queues", json=wire))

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
        page_size: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> Page:
        w = self._req("GET", "/v1/queues", params=_prune(
            name_prefix=name_prefix, page_size=page_size, page_token=page_token))
        return Page(
            items=[Queue.from_wire(q) for q in w.get("queues", [])],
            next_page_token=w.get("next_page_token"),
        )

    def delete_queue(self, name: str) -> None:
        self._req("DELETE", f"/v1/queues/{_seg(name)}")

    def pause_queue(self, name: str) -> Queue:
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:pause"))

    def resume_queue(self, name: str) -> Queue:
        """Resume a paused queue; also ends a Retry-After cooldown early."""
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:resume"))

    def purge_queue(self, name: str) -> Queue:
        """Delete every task created up to now (exact watermark)."""
        return Queue.from_wire(self._req("POST", f"/v1/queues/{_seg(name)}:purge"))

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
    ) -> Task:
        """Enqueue a task. With ``create_queue``, a queue that doesn't exist
        yet is created from that config first; an existing queue is used
        unchanged (the config is ignored).

        ``expires_at`` (or ``expire_after_seconds`` from now): a task that
        hasn't started a delivery by then is never delivered; it goes to the
        dead-letter queue (reason ``expired``) or ends in state ``expired``.
        It must be after the scheduled time."""
        wire = _task_create_wire(
            task_id=task_id, url=url, path=path, method=method, headers=headers,
            body=body, json_body=json_body, schedule_time=schedule_time,
            delay_seconds=delay_seconds, dispatch_deadline_seconds=dispatch_deadline_seconds,
            retry=retry, create_queue=create_queue,
            expires_at=expires_at, expire_after_seconds=expire_after_seconds,
        )
        return Task.from_wire(self._req("POST", f"/v1/queues/{_seg(queue)}/tasks", json=wire))

    def create_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
    ) -> List[BatchResult]:
        """Batch enqueue (≤500). Each item is the kwargs of create_task.
        ``create_queue`` works as on create_task, for the whole batch."""
        w = self._req("POST", f"/v1/queues/{_seg(queue)}/tasks:batch",
                      json=_batch_wire(tasks, create_queue))
        return [BatchResult.from_wire(r) for r in w.get("results", [])]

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
        self._req("DELETE", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}")

    def run_task(self, queue: str, task_id: str) -> Task:
        """Force immediate dispatch (bypasses rate limits and PAUSED)."""
        return Task.from_wire(self._req("POST", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}:run"))

    def list_attempts(self, queue: str, task_id: str) -> List[Attempt]:
        w = self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}/attempts")
        return [Attempt.from_wire(a) for a in w.get("attempts", [])]


class AsyncPushq:
    """Async twin of Pushq with the same method surface."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        *,
        timeout: float = 30.0,
        client: Optional[httpx.AsyncClient] = None,
    ):
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._http = client or httpx.AsyncClient(
            base_url=_base(base_url), headers=headers, timeout=timeout
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> "AsyncPushq":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def _req(self, method: str, path: str, json: Any = None, params: Any = None) -> Any:
        resp = await self._http.request(method, path, json=json, params=params)
        _raise_for(resp)
        if resp.status_code == 204 or not resp.content:
            return None
        return resp.json()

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

    async def pause_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:pause"))

    async def resume_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:resume"))

    async def purge_queue(self, name: str) -> Queue:
        return Queue.from_wire(await self._req("POST", f"/v1/queues/{_seg(name)}:purge"))

    async def delete_queue(self, name: str) -> None:
        await self._req("DELETE", f"/v1/queues/{_seg(name)}")

    async def queue_stats(self, name: str, *, id_prefix: Optional[str] = None) -> QueueStats:
        w = await self._req("GET", f"/v1/queues/{_seg(name)}/stats", params=_prune(id_prefix=id_prefix))
        return QueueStats.from_wire(w)

    async def create_task(self, queue: str, **kwargs: Any) -> Task:
        wire = _task_create_wire(
            task_id=kwargs.get("task_id"), url=kwargs.get("url"), path=kwargs.get("path"),
            method=kwargs.get("method"), headers=kwargs.get("headers"), body=kwargs.get("body"),
            json_body=kwargs.get("json_body"), schedule_time=kwargs.get("schedule_time"),
            delay_seconds=kwargs.get("delay_seconds"),
            dispatch_deadline_seconds=kwargs.get("dispatch_deadline_seconds"),
            retry=kwargs.get("retry"), create_queue=kwargs.get("create_queue"),
            expires_at=kwargs.get("expires_at"),
            expire_after_seconds=kwargs.get("expire_after_seconds"),
        )
        return Task.from_wire(await self._req("POST", f"/v1/queues/{_seg(queue)}/tasks", json=wire))

    async def create_tasks(
        self,
        queue: str,
        tasks: Iterable[Dict[str, Any]],
        *,
        create_queue: Union[QueueConfig, Dict[str, Any], None] = None,
    ) -> List[BatchResult]:
        w = await self._req("POST", f"/v1/queues/{_seg(queue)}/tasks:batch",
                            json=_batch_wire(tasks, create_queue))
        return [BatchResult.from_wire(r) for r in w.get("results", [])]

    async def get_task(self, queue: str, task_id: str, *, view: str = "basic") -> Task:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}", params={"view": view})
        return Task.from_wire(w)

    async def list_tasks(self, queue: str, **kwargs: Any) -> Page:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks", params=_prune(
            state=kwargs.get("state"), id_prefix=kwargs.get("id_prefix"),
            view=kwargs.get("view"), page_size=kwargs.get("page_size"),
            page_token=kwargs.get("page_token")))
        return Page(
            items=[Task.from_wire(t) for t in w.get("tasks", [])],
            next_page_token=w.get("next_page_token"),
        )

    async def delete_task(self, queue: str, task_id: str) -> None:
        await self._req("DELETE", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}")

    async def run_task(self, queue: str, task_id: str) -> Task:
        return Task.from_wire(await self._req("POST", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}:run"))

    async def list_attempts(self, queue: str, task_id: str) -> List[Attempt]:
        w = await self._req("GET", f"/v1/queues/{_seg(queue)}/tasks/{_seg(task_id)}/attempts")
        return [Attempt.from_wire(a) for a in w.get("attempts", [])]


__all__ = ["Pushq", "AsyncPushq", "PushqError", "UNSET"]
