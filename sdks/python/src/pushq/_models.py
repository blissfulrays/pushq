"""Dataclass models mirroring the pushq API (snake_case wire format)."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Union

_ISO_RE = re.compile(r"^(.*?)(?:\.(\d+))?([+-]\d{2}:\d{2})$")


def _dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    v = value.replace("Z", "+00:00")
    # Python < 3.11 only accepts 3- or 6-digit fractions; RFC 3339 allows any.
    m = _ISO_RE.match(v)
    if m:
        frac = ((m.group(2) or "") + "000000")[:6]
        v = f"{m.group(1)}.{frac}{m.group(3)}"
    return datetime.fromisoformat(v)


@dataclass
class RateLimits:
    """Queue rate limits.

    ``max_dispatches_per_hour`` sets the rate per hour instead of per second,
    spread evenly across the hour. It cannot be combined with
    ``max_dispatches_per_second`` or ``max_burst_size``. On ``patch_queue``,
    setting it switches the queue to hourly mode; setting
    ``max_dispatches_per_second`` switches it back. On a returned queue it is
    set only in hourly mode, and ``max_dispatches_per_second`` is derived from it.

    ``min_dispatches_per_hour`` / ``min_dispatches_per_second`` are the floor
    a ``Pushq-Rate-Factor`` response header can lower the rate to (use the one
    matching the queue's mode; default 1 per hour). ``override_duration_seconds``
    is how long a rate factor's override lasts (default 21600, 6 hours).
    """

    max_dispatches_per_second: Optional[float] = None
    max_burst_size: Optional[int] = None
    max_concurrent_dispatches: Optional[int] = None
    max_dispatches_per_hour: Optional[int] = None
    min_dispatches_per_second: Optional[float] = None
    min_dispatches_per_hour: Optional[int] = None
    override_duration_seconds: Optional[float] = None

    def to_wire(self) -> Dict[str, Any]:
        return _prune(
            max_dispatches_per_second=self.max_dispatches_per_second,
            max_dispatches_per_hour=self.max_dispatches_per_hour,
            max_burst_size=self.max_burst_size,
            max_concurrent_dispatches=self.max_concurrent_dispatches,
            min_dispatches_per_second=self.min_dispatches_per_second,
            min_dispatches_per_hour=self.min_dispatches_per_hour,
            override_duration_seconds=self.override_duration_seconds,
        )

    @classmethod
    def from_wire(cls, w: Optional[Dict[str, Any]]) -> "RateLimits":
        w = w or {}
        return cls(
            max_dispatches_per_second=w.get("max_dispatches_per_second"),
            max_burst_size=w.get("max_burst_size"),
            max_concurrent_dispatches=w.get("max_concurrent_dispatches"),
            max_dispatches_per_hour=w.get("max_dispatches_per_hour"),
            min_dispatches_per_second=w.get("min_dispatches_per_second"),
            min_dispatches_per_hour=w.get("min_dispatches_per_hour"),
            override_duration_seconds=w.get("override_duration_seconds"),
        )


@dataclass
class RateLimitOverride:
    """A temporary rate that replaces the queue's base rate until it expires.

    Set it with ``patch_queue(name, rate_limit_override=RateLimitOverride(...))``
    and clear it with ``rate_limit_override=None``. Give the rate in the
    queue's own unit (``max_dispatches_per_hour`` on an hourly queue,
    ``max_dispatches_per_second`` and optionally ``max_burst_size`` otherwise)
    and either ``expires_in_seconds`` or ``expires_at``.

    On a returned queue, ``expires_at`` is set and ``source`` says who set it:
    ``"api"`` (a PATCH) or ``"response"`` (a ``Pushq-Rate-Factor`` header).
    """

    max_dispatches_per_second: Optional[float] = None
    max_dispatches_per_hour: Optional[int] = None
    max_burst_size: Optional[int] = None
    expires_in_seconds: Optional[float] = None
    expires_at: Optional[Union[datetime, str]] = None
    source: Optional[str] = None

    def to_wire(self) -> Dict[str, Any]:
        return _prune(
            max_dispatches_per_second=self.max_dispatches_per_second,
            max_dispatches_per_hour=self.max_dispatches_per_hour,
            max_burst_size=self.max_burst_size,
            expires_in_seconds=self.expires_in_seconds,
            expires_at=_iso(self.expires_at),
        )

    @classmethod
    def from_wire(cls, w: Optional[Dict[str, Any]]) -> Optional["RateLimitOverride"]:
        if not w:
            return None
        return cls(
            max_dispatches_per_second=w.get("max_dispatches_per_second"),
            max_dispatches_per_hour=w.get("max_dispatches_per_hour"),
            max_burst_size=w.get("max_burst_size"),
            expires_at=_dt(w.get("expires_at")),
            source=w.get("source"),
        )


@dataclass
class Cooldown:
    """The 429/503 response with Retry-After that set a queue's cooldown."""

    status: int
    task_id: Optional[str]
    started_at: Optional[datetime]
    until: Optional[datetime]

    @classmethod
    def from_wire(cls, w: Optional[Dict[str, Any]]) -> Optional["Cooldown"]:
        if not w:
            return None
        return cls(
            status=w.get("status", 0),
            task_id=w.get("task_id"),
            started_at=_dt(w.get("started_at")),
            until=_dt(w.get("until")),
        )


@dataclass
class Retry:
    """GCP Cloud Tasks retry semantics. On a task, any subset overrides the queue config.

    The Retry-After settings apply to queues only (a task's retry override
    doesn't take them): ``max_cooldown_seconds`` caps how long a 429/503 with
    Retry-After stops the queue (0-86400, default 30);
    ``retry_after_counts_as_attempt=False`` stops those retries from using up
    ``max_attempts``; ``max_retry_after_retries`` then caps them (default 100).
    """

    max_attempts: Optional[int] = None
    max_retry_duration_seconds: Optional[float] = None
    min_backoff_seconds: Optional[float] = None
    max_backoff_seconds: Optional[float] = None
    max_doublings: Optional[int] = None
    max_cooldown_seconds: Optional[float] = None
    retry_after_counts_as_attempt: Optional[bool] = None
    max_retry_after_retries: Optional[int] = None

    def to_wire(self) -> Dict[str, Any]:
        return _prune(
            max_attempts=self.max_attempts,
            max_retry_duration_seconds=self.max_retry_duration_seconds,
            min_backoff_seconds=self.min_backoff_seconds,
            max_backoff_seconds=self.max_backoff_seconds,
            max_doublings=self.max_doublings,
            max_cooldown_seconds=self.max_cooldown_seconds,
            retry_after_counts_as_attempt=self.retry_after_counts_as_attempt,
            max_retry_after_retries=self.max_retry_after_retries,
        )

    @classmethod
    def from_wire(cls, w: Optional[Dict[str, Any]]) -> Optional["Retry"]:
        if not w:
            return None
        return cls(
            max_attempts=w.get("max_attempts"),
            max_retry_duration_seconds=w.get("max_retry_duration_seconds"),
            min_backoff_seconds=w.get("min_backoff_seconds"),
            max_backoff_seconds=w.get("max_backoff_seconds"),
            max_doublings=w.get("max_doublings"),
            max_cooldown_seconds=w.get("max_cooldown_seconds"),
            retry_after_counts_as_attempt=w.get("retry_after_counts_as_attempt"),
            max_retry_after_retries=w.get("max_retry_after_retries"),
        )


@dataclass
class Target:
    base_url: Optional[str] = None
    method: Optional[str] = None
    headers: Optional[Dict[str, str]] = None
    signing_secret: Optional[str] = None
    """On upsert: None keeps the stored secret, "" clears it."""

    def to_wire(self) -> Dict[str, Any]:
        return _prune(
            base_url=self.base_url,
            method=self.method,
            headers=self.headers,
            signing_secret=self.signing_secret,
        )


@dataclass
class Queue:
    name: str
    state: str
    rate_limits: RateLimits
    retry: Retry
    target_base_url: Optional[str]
    target_method: Optional[str]
    target_headers: Optional[Dict[str, str]]
    has_signing_secret: bool
    dead_letter_queue: Optional[str]
    purged_at: Optional[datetime]
    created_at: Optional[datetime]
    updated_at: Optional[datetime]
    rate_limit_override: Optional[RateLimitOverride] = None
    """The temporary rate in force, or None."""
    effective_rate_limits: Optional[RateLimits] = None
    """What dispatching uses now: the override while active, else rate_limits."""
    cooldown_until: Optional[datetime] = None
    """While a Retry-After cooldown runs, no new deliveries start before this."""
    last_cooldown: Optional[Cooldown] = None
    """The response that set the current or most recent cooldown."""
    task_count: Optional[int] = None
    """Unfinished tasks (pending, scheduled or running); set only by
    ``list_queues(task_counts=True)``."""

    @classmethod
    def from_wire(cls, w: Dict[str, Any]) -> "Queue":
        tg = w.get("target") or {}
        eff = w.get("effective_rate_limits")
        return cls(
            name=w["name"],
            state=w["state"],
            rate_limits=RateLimits.from_wire(w.get("rate_limits")),
            retry=Retry.from_wire(w.get("retry")) or Retry(),
            target_base_url=tg.get("base_url"),
            target_method=tg.get("method"),
            target_headers=tg.get("headers"),
            has_signing_secret=bool(tg.get("has_signing_secret")),
            dead_letter_queue=w.get("dead_letter_queue"),
            purged_at=_dt(w.get("purged_at")),
            created_at=_dt(w.get("created_at")),
            updated_at=_dt(w.get("updated_at")),
            rate_limit_override=RateLimitOverride.from_wire(w.get("rate_limit_override")),
            effective_rate_limits=RateLimits.from_wire(eff) if eff else None,
            cooldown_until=_dt(w.get("cooldown_until")),
            last_cooldown=Cooldown.from_wire(w.get("last_cooldown")),
            task_count=w.get("task_count"),
        )


@dataclass
class QueueCounts:
    """How many queues are in each run state (``count_queues``)."""

    total: int = 0
    running: int = 0
    paused: int = 0
    disabled: int = 0

    @classmethod
    def from_wire(cls, w: Optional[Dict[str, Any]]) -> "QueueCounts":
        w = w or {}
        return cls(
            total=w.get("total", 0),
            running=w.get("running", 0),
            paused=w.get("paused", 0),
            disabled=w.get("disabled", 0),
        )


@dataclass
class QueueStats:
    state: str
    pending: int
    running: int
    succeeded: int
    failed: int
    scheduled_future: int
    oldest_due_at: Optional[datetime]
    oldest_due_age_seconds: Optional[float]
    dispatched_last_1m: int
    errors_last_1m: int
    dispatched_last_1h: int
    errors_last_1h: int
    last_purge: Optional[datetime]
    expired: int = 0
    expired_last_1m: int = 0
    expired_last_1h: int = 0

    @classmethod
    def from_wire(cls, w: Dict[str, Any]) -> "QueueStats":
        return cls(
            state=w.get("state", ""),
            pending=w.get("pending", 0),
            running=w.get("running", 0),
            succeeded=w.get("succeeded", 0),
            failed=w.get("failed", 0),
            scheduled_future=w.get("scheduled_future", 0),
            oldest_due_at=_dt(w.get("oldest_due_at")),
            oldest_due_age_seconds=w.get("oldest_due_age_seconds"),
            dispatched_last_1m=w.get("dispatched_last_1m", 0),
            errors_last_1m=w.get("errors_last_1m", 0),
            dispatched_last_1h=w.get("dispatched_last_1h", 0),
            errors_last_1h=w.get("errors_last_1h", 0),
            last_purge=_dt(w.get("last_purge")),
            expired=w.get("expired", 0),
            expired_last_1m=w.get("expired_last_1m", 0),
            expired_last_1h=w.get("expired_last_1h", 0),
        )


@dataclass
class LastAttempt:
    at: Optional[datetime]
    status: Optional[int]
    error: Optional[str]


@dataclass
class Task:
    id: str
    queue: str
    state: str
    url: str
    method: str
    headers: Optional[Dict[str, str]]
    body: Optional[bytes]
    schedule_time: Optional[datetime]
    created_at: Optional[datetime]
    dispatch_deadline_seconds: float
    retry: Optional[Retry]
    dispatch_count: int
    response_count: int
    first_attempt_at: Optional[datetime]
    finished_at: Optional[datetime]
    last_attempt: Optional[LastAttempt]
    expires_at: Optional[datetime] = None
    """Never delivered from this time on (state "expired")."""
    retry_after_retries: int = 0
    """Retries after 429/503 Retry-After that didn't count as attempts."""

    @classmethod
    def from_wire(cls, w: Dict[str, Any]) -> "Task":
        import base64

        la = w.get("last_attempt")
        return cls(
            id=w["id"],
            queue=w["queue"],
            state=w["state"],
            url=w.get("url", ""),
            method=w.get("method", ""),
            headers=w.get("headers"),
            body=base64.b64decode(w["body_base64"]) if w.get("body_base64") else None,
            schedule_time=_dt(w.get("schedule_time")),
            created_at=_dt(w.get("created_at")),
            dispatch_deadline_seconds=w.get("dispatch_deadline_seconds", 0),
            retry=Retry.from_wire(w.get("retry")),
            dispatch_count=w.get("dispatch_count", 0),
            response_count=w.get("response_count", 0),
            first_attempt_at=_dt(w.get("first_attempt_at")),
            finished_at=_dt(w.get("finished_at")),
            last_attempt=LastAttempt(
                at=_dt(la.get("at")), status=la.get("status"), error=la.get("error")
            )
            if la
            else None,
            expires_at=_dt(w.get("expires_at")),
            retry_after_retries=w.get("retry_after_retries", 0),
        )


@dataclass
class Attempt:
    number: int
    dispatch_time: Optional[datetime]
    response_time: Optional[datetime]
    response_status: Optional[int]
    error_kind: Optional[str]
    error_snippet: Optional[str]
    duration_ms: int

    @classmethod
    def from_wire(cls, w: Dict[str, Any]) -> "Attempt":
        return cls(
            number=w.get("number", 0),
            dispatch_time=_dt(w.get("dispatch_time")),
            response_time=_dt(w.get("response_time")),
            response_status=w.get("response_status"),
            error_kind=w.get("error_kind"),
            error_snippet=w.get("error_snippet"),
            duration_ms=w.get("duration_ms", 0),
        )


@dataclass
class BatchError:
    code: str
    detail: str


@dataclass
class BatchResult:
    index: int
    task: Optional[Task]
    error: Optional[BatchError]

    @classmethod
    def from_wire(cls, w: Dict[str, Any]) -> "BatchResult":
        err = w.get("error")
        return cls(
            index=w.get("index", 0),
            task=Task.from_wire(w["task"]) if w.get("task") else None,
            error=BatchError(code=err["code"], detail=err.get("detail", "")) if err else None,
        )


@dataclass
class Page:
    items: List[Any] = field(default_factory=list)
    next_page_token: Optional[str] = None


@dataclass
class QueueConfig:
    """Settings for a queue created on enqueue: pass it as
    ``create_task(..., create_queue=QueueConfig(...))``. It is used only when
    the queue doesn't exist yet; an existing queue is never changed by it.
    Unset fields take the server defaults."""

    rate_limits: Optional[RateLimits] = None
    retry: Optional["Retry"] = None
    target: Optional["Target"] = None
    dead_letter_queue: Optional[str] = None

    def to_wire(self) -> Dict[str, Any]:
        return _prune(
            rate_limits=self.rate_limits.to_wire() if self.rate_limits else None,
            retry=self.retry.to_wire() if self.retry else None,
            target=self.target.to_wire() if self.target else None,
            dead_letter_queue=self.dead_letter_queue,
        )


def _iso(v: Optional[Union[datetime, str]]) -> Optional[str]:
    """A datetime as RFC 3339 (naive = UTC); strings pass through."""
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.isoformat()
    return v


def _prune(**kwargs: Any) -> Dict[str, Any]:
    return {k: v for k, v in kwargs.items() if v is not None}
