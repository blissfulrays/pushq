"""``S3Store``: a fallback store in an S3 bucket (``pip install "pushq[s3]"``).

Records are kept at ``<prefix>pending/<key>.json`` and claims at
``<prefix>locks/<key>.lock``. Claims use conditional writes (``If-None-Match:
*`` to create a lock, ``If-Match: <etag>`` to take over an expired one). On
an S3-compatible backend without conditional writes (it answers 501 or 400
InvalidArgument), the lock is written unconditionally and the claim
succeeds; correctness then rests on pushq's task_id dedup.

The IAM policy needs ``s3:PutObject``, ``s3:GetObject`` and
``s3:DeleteObject`` on ``arn:aws:s3:::<bucket>/<prefix>*``, and
``s3:ListBucket`` on the bucket with an ``s3:prefix`` condition of
``<prefix>*``.
"""
from __future__ import annotations

import importlib
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from ._fallback import StoreFull, _check_key, _lock_body, _lock_expired, _lock_owner

__all__ = ["S3Store", "StoreFull"]


def _error(exc: BaseException) -> Tuple[str, int]:
    """(error code, HTTP status) of a botocore ClientError, else ("", 0)."""
    resp = getattr(exc, "response", None)
    if not isinstance(resp, dict):
        return "", 0
    code = str((resp.get("Error") or {}).get("Code") or "")
    try:
        status = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
    except (TypeError, ValueError):
        status = 0
    return code, status


def _missing(exc: BaseException) -> bool:
    code, status = _error(exc)
    return code in ("NoSuchKey", "404", "NotFound") or status == 404


def _precondition_failed(exc: BaseException) -> bool:
    """412 (the condition failed) or 409 (a concurrent conditional write won)."""
    code, status = _error(exc)
    return status in (409, 412) or code in ("PreconditionFailed", "ConditionalRequestConflict")


def _unsupported(exc: BaseException) -> bool:
    """The backend doesn't support conditional writes."""
    code, status = _error(exc)
    return status == 501 or code == "NotImplemented" or (status == 400 and code == "InvalidArgument")


class S3Store:
    """A fallback store in an S3 bucket, shareable by any number of
    processes (and pushq SDKs in other languages).

    ``client`` is a boto3 S3 client (``boto3.client("s3")``); without one, a
    client is built from the standard AWS credential and region chain.
    ``sse`` turns on server-side encryption of what's written: ``"AES256"``,
    or ``"aws:kms"`` with an optional ``kms_key_id``. ``max_records`` (no
    limit by default) makes ``put`` raise ``StoreFull`` for a new record
    when the store already holds that many.

    boto3 is synchronous; ``AsyncPushq`` calls the store in a worker thread.
    """

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "pushq/",
        client: Any = None,
        sse: Optional[str] = None,
        kms_key_id: Optional[str] = None,
        max_records: Optional[int] = None,
    ):
        if not bucket:
            raise ValueError("pushq: S3Store needs a bucket")
        if sse not in (None, "AES256", "aws:kms"):
            raise ValueError('pushq: sse must be None, "AES256" or "aws:kms"')
        if kms_key_id and sse != "aws:kms":
            raise ValueError('pushq: kms_key_id needs sse="aws:kms"')
        if prefix and not prefix.endswith("/"):
            prefix += "/"
        if client is None:
            try:
                boto3 = importlib.import_module("boto3")
            except ImportError as e:
                raise ImportError('pushq: S3Store needs boto3: pip install "pushq[s3]"') from e
            client = boto3.client("s3")
        self.bucket = bucket
        self.prefix = prefix
        self.max_records = max_records
        self._s3 = client
        self._sse: Dict[str, str] = {}
        if sse:
            self._sse["ServerSideEncryption"] = sse
        if kms_key_id:
            self._sse["SSEKMSKeyId"] = kms_key_id

    def _record(self, key: str) -> str:
        return f"{self.prefix}pending/{_check_key(key)}.json"

    def _lock(self, key: str) -> str:
        return f"{self.prefix}locks/{_check_key(key)}.lock"

    def _put(self, name: str, data: bytes, **cond: str) -> None:
        self._s3.put_object(Bucket=self.bucket, Key=name, Body=data,
                            ContentType="application/json", **self._sse, **cond)

    def _get(self, name: str) -> Optional[Tuple[bytes, str, Any]]:
        try:
            obj = self._s3.get_object(Bucket=self.bucket, Key=name)
        except Exception as e:
            if _missing(e):
                return None
            raise
        body = obj["Body"]
        try:
            data = body.read()
        finally:
            close = getattr(body, "close", None)
            if close is not None:
                close()
        return bytes(data), str(obj.get("ETag") or ""), obj.get("LastModified")

    def put(self, key: str, data: bytes) -> None:
        name = self._record(key)
        if self.max_records is not None:
            keys = self.list()
            if key not in keys and len(keys) >= self.max_records:
                raise StoreFull(f"pushq: fallback store is full ({len(keys)} records, "
                                f"max_records={self.max_records})")
        self._put(name, data)

    def get(self, key: str) -> Optional[bytes]:
        got = self._get(self._record(key))
        return got[0] if got is not None else None

    def list(self) -> List[str]:
        start = f"{self.prefix}pending/"
        keys: List[str] = []
        for page in self._s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=start):
            for obj in page.get("Contents") or ():
                rest = str(obj["Key"])[len(start):]
                if rest.endswith(".json") and "/" not in rest:
                    keys.append(rest[:-5])
        return keys

    def delete(self, key: str) -> None:
        for name in (self._record(key), self._lock(key)):
            try:
                self._s3.delete_object(Bucket=self.bucket, Key=name)
            except Exception as e:
                if not _missing(e):
                    raise

    def try_claim(self, key: str, owner: str, lease: float) -> bool:
        name = self._lock(key)
        body = _lock_body(owner, lease)
        for attempt in range(2):
            try:
                self._put(name, body, IfNoneMatch="*")
                return True
            except Exception as e:
                if _unsupported(e):
                    self._put(name, body)
                    return True
                if not _precondition_failed(e):
                    raise
            got = self._get(name)
            if got is None:
                if attempt:
                    return False
                continue  # released meanwhile: try to create it again
            data, etag, modified = got
            if not _lock_expired(data, modified if isinstance(modified, datetime) else None):
                return False
            try:
                self._put(name, body, IfMatch=etag)
                return True
            except Exception as e:
                if _unsupported(e):
                    self._put(name, body)
                    return True
                if _precondition_failed(e) or _missing(e):
                    return False  # someone else took it over first
                raise
        return False

    def release(self, key: str, owner: str) -> None:
        name = self._lock(key)
        try:
            got = self._get(name)
            if got is not None and _lock_owner(got[0]) == owner:
                self._s3.delete_object(Bucket=self.bucket, Key=name)
        except Exception:
            pass  # best effort: the lock expires anyway
