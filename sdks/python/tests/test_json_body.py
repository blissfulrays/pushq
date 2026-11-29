"""json_body accepts Pydantic models, dataclasses and other typed values."""
import asyncio
import dataclasses
import enum
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import List, Optional

import httpx
import pytest

from pushq import AsyncPushq, Pushq

pydantic = pytest.importorskip("pydantic")

TASK = {
    "id": "t1", "queue": "q", "url": "https://a.example/x", "method": "POST",
    "state": "pending", "schedule_time": "2026-01-01T00:00:00Z",
    "created_at": "2026-01-01T00:00:00Z", "attempt_count": 0,
}


def recorder():
    sent: List[dict] = []

    def handler(req: httpx.Request) -> httpx.Response:
        sent.append(json.loads(req.content))
        if req.url.path.endswith(":batch"):
            return httpx.Response(200, json={"results": [{"task": TASK}]})
        return httpx.Response(201, json=TASK)

    return sent, httpx.MockTransport(handler)


class Plan(enum.Enum):
    PRO = "pro"


class Address(pydantic.BaseModel):
    city: str


class SendDM(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(populate_by_name=True)

    account_id: int = pydantic.Field(alias="accountId")
    text: str
    at: datetime
    plan: Plan
    ref: uuid.UUID
    amount: Decimal
    address: Address
    note: Optional[str] = None


def make_model() -> SendDM:
    return SendDM(
        account_id=42, text="hi", at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        plan=Plan.PRO, ref=uuid.UUID(int=1), amount=Decimal("9.50"),
        address=Address(city="Pune"),
    )


EXPECTED = {
    "accountId": 42, "text": "hi", "at": "2026-01-02T03:04:05Z", "plan": "pro",
    "ref": "00000000-0000-0000-0000-000000000001", "amount": "9.50",
    "address": {"city": "Pune"}, "note": None,
}


def test_pydantic_model():
    sent, transport = recorder()
    with Pushq(client=httpx.Client(base_url="http://x", transport=transport)) as pq:
        pq.create_task("q", url="https://a.example/x", json_body=make_model())
    assert sent[0]["json_body"] == EXPECTED


def test_models_nested_in_containers_and_batch():
    sent, transport = recorder()
    with Pushq(client=httpx.Client(base_url="http://x", transport=transport)) as pq:
        pq.create_tasks("q", [{"url": "https://a.example/x",
                               "json_body": {"items": [make_model()], "plan": Plan.PRO}}])
    assert sent[0]["tasks"][0]["json_body"] == {"items": [EXPECTED], "plan": "pro"}


def test_pydantic_v1_api():
    v1 = pytest.importorskip("pydantic.v1")

    class Legacy(v1.BaseModel):
        n: int
        at: datetime

    sent, transport = recorder()
    with Pushq(client=httpx.Client(base_url="http://x", transport=transport)) as pq:
        pq.create_task("q", url="https://a.example/x",
                       json_body=Legacy(n=1, at=datetime(2026, 1, 1, tzinfo=timezone.utc)))
    assert sent[0]["json_body"] == {"n": 1, "at": "2026-01-01T00:00:00+00:00"}


@dataclasses.dataclass
class Job:
    id: int
    tags: tuple
    when: datetime


def test_dataclass():
    sent, transport = recorder()
    with Pushq(client=httpx.Client(base_url="http://x", transport=transport)) as pq:
        pq.create_task("q", url="https://a.example/x",
                       json_body=Job(1, ("a", "b"), datetime(2026, 1, 1, tzinfo=timezone.utc)))
    assert sent[0]["json_body"] == {"id": 1, "tags": ["a", "b"], "when": "2026-01-01T00:00:00+00:00"}


def test_async_client():
    sent, transport = recorder()

    async def run():
        pq = AsyncPushq(client=httpx.AsyncClient(base_url="http://x", transport=transport))
        try:
            await pq.create_task("q", url="https://a.example/x", json_body=make_model())
        finally:
            await pq.aclose()

    asyncio.run(run())
    assert sent[0]["json_body"] == EXPECTED


def test_unsupported_type_is_a_clear_error():
    with Pushq(client=httpx.Client(base_url="http://x")) as pq:
        with pytest.raises(TypeError, match="not JSON-serializable"):
            pq.create_task("q", url="https://a.example/x", json_body={"x": object()})
