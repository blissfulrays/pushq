"""API errors (shared by the clients and the fallback store)."""
from __future__ import annotations

import httpx


class PushqError(Exception):
    """Raised for any non-2xx API response (RFC 9457 problem+json)."""

    def __init__(self, status: int, code: str, detail: str):
        super().__init__(f"pushq: {code} ({status}): {detail}")
        self.status = status
        self.code = code
        self.detail = detail

    def is_code(self, code: str) -> bool:
        """True when the error's code is ``code`` (e.g. ``"already_exists"``)."""
        return self.code == code


def _error_for(resp: httpx.Response) -> PushqError:
    code, detail = "internal", resp.text[:200]
    try:
        body = resp.json()
        code = body.get("code", code)
        detail = body.get("detail") or body.get("title") or detail
    except Exception:
        pass
    return PushqError(resp.status_code, code, detail)
