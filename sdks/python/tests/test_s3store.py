"""S3Store: against an S3 emulator (moto) when PUSHQ_S3_ENDPOINT is set and
boto3 is installed, plus stubbed-client tests that need neither."""
import json
import os
import secrets
from datetime import datetime, timedelta, timezone

import pytest

from pushq import StoreFull
from pushq._fallback import _lock_body, _lock_owner
from pushq.s3 import S3Store

ENDPOINT = os.environ.get("PUSHQ_S3_ENDPOINT")


def s3_client():
    boto3 = pytest.importorskip("boto3")
    from botocore.config import Config

    return boto3.client(
        "s3", endpoint_url=ENDPOINT, region_name="us-east-1",
        aws_access_key_id="test", aws_secret_access_key="test",
        config=Config(s3={"addressing_style": "path"}),
    )


def new_bucket(client):
    name = f"pushq-py-{secrets.token_hex(4)}"
    client.create_bucket(Bucket=name)
    return name


@pytest.fixture
def s3():
    if not ENDPOINT:
        pytest.skip("PUSHQ_S3_ENDPOINT not set")
    client = s3_client()
    return client, new_bucket(client)


def test_s3_put_get_list_delete(s3):
    client, bucket = s3
    store = S3Store(bucket, prefix="app", client=client, sse="AES256")
    assert store.prefix == "app/"
    assert store.list() == [] and store.get("k1") is None
    store.put("k1", b'{"a":1}')
    store.put("k2", b"two")
    store.put("k1", b"uno")
    assert sorted(store.list()) == ["k1", "k2"] and store.get("k1") == b"uno"
    head = client.head_object(Bucket=bucket, Key="app/pending/k1.json")
    assert head["ContentType"] == "application/json" and head["ServerSideEncryption"] == "AES256"
    # Other objects under the prefix aren't records.
    client.put_object(Bucket=bucket, Key="app/pending/nested/x.json", Body=b"x")
    client.put_object(Bucket=bucket, Key="app/other.json", Body=b"x")
    assert store.try_claim("k2", "me", 60)
    assert sorted(store.list()) == ["k1", "k2"]
    store.delete("k2")
    store.delete("k2")  # idempotent
    assert store.list() == ["k1"]
    assert "Contents" not in client.list_objects_v2(Bucket=bucket, Prefix="app/locks/")


def test_s3_claims(s3):
    client, bucket = s3
    store = S3Store(bucket, client=client)
    store.put("k", b"x")
    assert store.try_claim("k", "alice", 60)
    assert not store.try_claim("k", "bob", 60)
    assert not store.try_claim("k", "alice", 60)  # not re-entrant
    store.release("k", "bob")  # not bob's
    assert not store.try_claim("k", "bob", 60)
    store.release("k", "alice")
    assert store.try_claim("k", "bob", 60)
    # Expired: taken over with If-Match.
    client.put_object(Bucket=bucket, Key="pushq/locks/k.lock", Body=_lock_body("bob", -5))
    assert store.try_claim("k", "carol", 60)
    lock = client.get_object(Bucket=bucket, Key="pushq/locks/k.lock")["Body"].read()
    assert _lock_owner(lock) == "carol"
    # A lock that isn't JSON expires one lease after LastModified.
    client.put_object(Bucket=bucket, Key="pushq/locks/k.lock", Body=b"garbage")
    assert not store.try_claim("k", "dave", 60)
    store.delete("k")
    assert client.list_objects_v2(Bucket=bucket).get("KeyCount") == 0


def test_s3_store_full(s3):
    client, bucket = s3
    store = S3Store(bucket, client=client, max_records=2)
    store.put("a", b"x")
    store.put("b", b"x")
    with pytest.raises(StoreFull):
        store.put("c", b"x")
    store.put("a", b"replace")  # replacing is allowed
    store.delete("b")
    store.put("c", b"x")
    assert sorted(store.list()) == ["a", "c"]


# --- stubbed client: paths moto doesn't exercise ---


class ClientError(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class Body:
    def __init__(self, data):
        self.data = data

    def read(self):
        return self.data


class StubS3:
    """In-memory S3 with conditional puts; ``fail`` maps a put condition
    ("IfNoneMatch", "IfMatch") to an error to raise instead."""

    def __init__(self, fail=None):
        self.objects = {}
        self.fail = fail or {}
        self.puts = []
        self.pages = None

    def put_object(self, Bucket, Key, Body, ContentType, **kw):
        self.puts.append((Key, kw))
        for cond in ("IfNoneMatch", "IfMatch"):
            if cond in kw and cond in self.fail:
                raise self.fail[cond]
        if kw.get("IfNoneMatch") == "*" and Key in self.objects:
            raise ClientError(412, "PreconditionFailed")
        if "IfMatch" in kw:
            if Key not in self.objects:
                raise ClientError(404, "NoSuchKey")
            if self.objects[Key][1] != kw["IfMatch"]:
                raise ClientError(412, "PreconditionFailed")
        self.objects[Key] = (Body, f'"{secrets.token_hex(4)}"', datetime.now(timezone.utc))

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError(404, "NoSuchKey")
        data, etag, modified = self.objects[Key]
        return {"Body": Body(data), "ETag": etag, "LastModified": modified}

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)

    def get_paginator(self, name):
        stub = self

        class P:
            def paginate(self, Bucket, Prefix):
                keys = sorted(k for k in stub.objects if k.startswith(Prefix))
                return [{"Contents": [{"Key": k} for k in keys[i:i + 2]]} for i in range(0, len(keys), 2)]

        return P()


@pytest.mark.parametrize("err", [ClientError(501, "NotImplemented"), ClientError(400, "InvalidArgument")])
def test_backend_without_conditional_writes_falls_back_to_plain_put(err):
    stub = StubS3(fail={"IfNoneMatch": err, "IfMatch": err})
    store = S3Store("b", client=stub)
    assert store.try_claim("k", "alice", 60)
    assert stub.puts[-1] == ("pushq/locks/k.lock", {})


def test_conditional_conflict_means_not_claimed():
    stub = StubS3(fail={"IfNoneMatch": ClientError(409, "ConditionalRequestConflict")})
    assert not S3Store("b", client=stub).try_claim("k", "alice", 60)
    stub = StubS3()
    store = S3Store("b", client=stub)
    stub.objects["pushq/locks/k.lock"] = (_lock_body("old", -1), '"e1"', datetime.now(timezone.utc))
    stub.fail = {"IfMatch": ClientError(412, "PreconditionFailed")}  # someone else took it over first
    assert not store.try_claim("k", "alice", 60)


def test_unreadable_lock_expires_after_a_lease():
    stub = StubS3()
    store = S3Store("b", client=stub)
    stub.objects["pushq/locks/k.lock"] = (b"", '"e1"', datetime.now(timezone.utc))
    assert not store.try_claim("k", "alice", 60)
    stub.objects["pushq/locks/k.lock"] = (b"", '"e1"', datetime.now(timezone.utc) - timedelta(seconds=61))
    assert store.try_claim("k", "alice", 60)
    assert stub.puts[-1][1] == {"IfMatch": '"e1"'}


def test_list_paginates_and_sse_kms_and_errors():
    stub = StubS3()
    store = S3Store("b", prefix="", client=stub, sse="aws:kms", kms_key_id="key-1")
    for k in ("a", "b", "c", "d", "e"):
        store.put(k, json.dumps({"k": k}).encode())
    assert sorted(store.list()) == ["a", "b", "c", "d", "e"]
    assert stub.puts[0][1] == {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key-1"}
    with pytest.raises(ValueError):
        S3Store("b", client=stub, sse="nope")
    with pytest.raises(ValueError):
        S3Store("b", client=stub, kms_key_id="k")
    with pytest.raises(ValueError):
        S3Store("", client=stub)

    class Denied(StubS3):
        def get_object(self, Bucket, Key):
            raise ClientError(403, "AccessDenied")

    with pytest.raises(ClientError):
        S3Store("b", client=Denied()).get("k")
