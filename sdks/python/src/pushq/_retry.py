"""Automatic retries of API requests (transport failures, 5xx, 429)."""
from __future__ import annotations

import errno
import os
import random
import socket
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import List, Optional, Set

import httpx


@dataclass(frozen=True)
class RetryConfig:
    """How the client retries a request that failed because of pushq or the
    network (not the delivery retries of a task, which ``Retry`` configures).

    Delays grow exponentially with full jitter: attempt *n* waits a random
    time between 0 and ``min(max_delay, initial_delay * 2**n)`` seconds, or
    the server's ``Retry-After`` on a 429/503. Retrying stops when the next
    wait would take the call past ``max_elapsed`` seconds in total; the last
    error is then raised as usual. ``max_elapsed=0`` disables retries.
    """

    max_elapsed: float = 30.0
    initial_delay: float = 0.5
    max_delay: float = 10.0

    @property
    def enabled(self) -> bool:
        return self.max_elapsed > 0


DEFAULT_RETRY = RetryConfig()


@dataclass
class Stats:
    """What a call's attempts did: how many were made, and whether one that
    failed and was retried may have reached the server."""

    attempts: int = 0
    reached: bool = False


# Retry classes.
SAFE = "safe"
"""Idempotent (or made idempotent): retry transport failures, 500/502/503/504 and 429."""
UNSENT = "unsent"
"""Not idempotent: retry only when the request never reached the server, and 429."""


def _not_sent(exc: BaseException) -> bool:
    """True when the error chain shows the connection was refused or the
    host name didn't resolve: the request never reached the server."""
    seen: Set[int] = set()
    stack: List[Optional[BaseException]] = [exc]
    while stack:
        e = stack.pop()
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        if isinstance(e, (ConnectionRefusedError, socket.gaierror)):
            return True
        if isinstance(e, OSError) and e.errno == errno.ECONNREFUSED:
            return True
        stack.append(e.__cause__)
        stack.append(e.__context__)
        stack.extend(getattr(e, "exceptions", ()) or ())  # ExceptionGroup
    return False


def not_sent(exc: BaseException) -> bool:
    """A connection refused or DNS failure: the request never reached pushq."""
    return isinstance(exc, httpx.ConnectError) and _not_sent(exc)


def retryable_exception(exc: BaseException, kind: str) -> bool:
    if not isinstance(exc, httpx.TransportError):
        return False
    if not_sent(exc):
        return True
    if kind == UNSENT:
        return False
    return isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError))


def retryable_status(status: int, kind: str) -> bool:
    if status == 429:
        return True
    if kind == UNSENT:
        return False
    return status in (500, 502, 503, 504)


def retry_after(resp: httpx.Response) -> Optional[float]:
    """Seconds from a Retry-After header (delta-seconds or HTTP date), on a 429/503."""
    if resp.status_code not in (429, 503):
        return None
    raw = (resp.headers.get("retry-after") or "").strip()
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())


def backoff(cfg: RetryConfig, n: int) -> float:
    """Full-jitter delay before retry number n (0-based)."""
    cap = min(cfg.max_delay, cfg.initial_delay * (2 ** min(n, 32)))
    return random.uniform(0, max(0.0, cap))


class Budget:
    """Tracks one call's retry budget."""

    def __init__(self, cfg: Optional[RetryConfig]):
        self.cfg = cfg if cfg is not None and cfg.enabled else None
        self.start = time.monotonic()

    def delay(self, retries_so_far: int, server_delay: Optional[float]) -> Optional[float]:
        """The wait before the next attempt, or None to give up."""
        if self.cfg is None:
            return None
        d = server_delay if server_delay is not None else backoff(self.cfg, retries_so_far)
        if time.monotonic() - self.start + d > self.cfg.max_elapsed:
            return None
        return d


def uuid7() -> str:
    """A UUIDv7 string: 48-bit unix ms timestamp, version 7, variant 10,
    the rest random (CSPRNG). Lowercase and hyphenated, like server ids."""
    ms = time.time_ns() // 1_000_000
    rnd = int.from_bytes(os.urandom(10), "big")
    rand_a = (rnd >> 62) & 0xFFF
    rand_b = rnd & ((1 << 62) - 1)
    value = ((ms & ((1 << 48) - 1)) << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b
    return str(uuid.UUID(int=value))
