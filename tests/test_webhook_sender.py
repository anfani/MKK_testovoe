import uuid
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from app.consumer.webhooks import WebhookDeliveryError, WebhookSender
from app.enums import PaymentStatus
from app.models import Payment


def make_payment() -> Payment:
    return Payment(
        id=uuid.uuid4(),
        amount=Decimal("10.50"),
        currency="USD",
        description="t",
        metadata_={"k": "v"},
        status=PaymentStatus.SUCCEEDED,
        idempotency_key="k",
        request_hash="h",
        webhook_url="http://receiver.example/webhook",
        created_at=datetime.now(UTC),
        processed_at=datetime.now(UTC),
    )


def make_sender(handler: object) -> tuple[WebhookSender, list[httpx.Request]]:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)  # type: ignore[operator]

    client = httpx.AsyncClient(transport=httpx.MockTransport(record))
    return WebhookSender(client), requests


async def test_send_posts_payload_once_on_success() -> None:
    sender, requests = make_sender(lambda request: httpx.Response(200))
    payment = make_payment()

    await sender.send(payment)

    assert len(requests) == 1
    request = requests[0]
    assert str(request.url) == payment.webhook_url
    import json

    body = json.loads(request.content)
    assert body["payment_id"] == str(payment.id)
    assert body["status"] == "succeeded"
    assert body["amount"] == "10.50"
    assert body["currency"] == "USD"
    assert body["metadata"] == {"k": "v"}
    assert body["processed_at"] is not None


async def test_non_2xx_raises_after_single_attempt() -> None:
    sender, requests = make_sender(lambda request: httpx.Response(500))

    with pytest.raises(WebhookDeliveryError):
        await sender.send(make_payment())

    assert len(requests) == 1


async def test_transport_error_raises() -> None:
    def explode(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    sender, _requests = make_sender(explode)

    with pytest.raises(WebhookDeliveryError):
        await sender.send(make_payment())
