import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from faststream.exceptions import RejectMessage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.consumer import handlers
from app.consumer.webhooks import WebhookDeliveryError
from app.enums import PaymentStatus
from app.models import Payment
from app.schemas import PaymentCreatedEvent
from app.services.gateway import GatewayEmulator
from app.settings import Settings

SETTINGS = Settings(_env_file=None)


class SpyBroker:
    def __init__(self, fail: bool = False) -> None:
        self.published: list[dict[str, Any]] = []
        self._fail = fail

    async def publish(self, message: Any, **kwargs: Any) -> None:
        if self._fail:
            raise ConnectionError("broker is down")
        self.published.append({"message": message, **kwargs})


class SpyWebhooks:
    def __init__(self, fail: bool = False) -> None:
        self.sent: list[Payment] = []
        self._fail = fail

    async def send(self, payment: Payment) -> None:
        if self._fail:
            raise WebhookDeliveryError("unreachable")
        self.sent.append(payment)


class SpyGateway(GatewayEmulator):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(delay_range=(0, 0), **kwargs)
        self.calls = 0

    async def charge(self, payment_id: uuid.UUID) -> Any:
        self.calls += 1
        return await super().charge(payment_id)


class FakeMsg:
    def __init__(self, headers: dict[str, Any] | None = None) -> None:
        self.headers = headers or {}
        self.message_id = "msg-1"
        self.correlation_id = "corr-1"


def make_event(payment_id: uuid.UUID) -> PaymentCreatedEvent:
    return PaymentCreatedEvent(
        event_id=uuid.uuid4(), payment_id=payment_id, occurred_at=datetime.now(UTC)
    )


async def seed_payment(
    session_factory: async_sessionmaker[AsyncSession], **overrides: Any
) -> Payment:
    payment = Payment(
        id=uuid.uuid4(),
        amount=Decimal("10.50"),
        currency="USD",
        description="t",
        metadata_={"k": "v"},
        status=PaymentStatus.PENDING,
        idempotency_key=str(uuid.uuid4()),
        request_hash="h",
        webhook_url="http://receiver.example/webhook",
    )
    for key, value in overrides.items():
        setattr(payment, key, value)
    async with session_factory() as session:
        session.add(payment)
        await session.commit()
    return payment


async def get_payment(
    session_factory: async_sessionmaker[AsyncSession], payment_id: uuid.UUID
) -> Payment:
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
    assert payment is not None
    return payment


async def test_success_path_commits_status_and_sends_webhook(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    gateway = SpyGateway(success_rate=1.0)
    webhooks = SpyWebhooks()

    await handlers.process_payment(payment.id, session_factory, gateway, webhooks)

    stored = await get_payment(session_factory, payment.id)
    assert stored.status == PaymentStatus.SUCCEEDED
    assert stored.processed_at is not None
    assert stored.webhook_delivered_at is not None
    assert [p.id for p in webhooks.sent] == [payment.id]
    assert webhooks.sent[0].status == PaymentStatus.SUCCEEDED


async def test_gateway_decline_is_final_and_webhook_still_sent(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    gateway = SpyGateway(success_rate=0.0)
    webhooks = SpyWebhooks()

    await handlers.process_payment(payment.id, session_factory, gateway, webhooks)

    stored = await get_payment(session_factory, payment.id)
    assert stored.status == PaymentStatus.FAILED
    assert stored.processed_at is not None
    assert webhooks.sent[0].status == PaymentStatus.FAILED


async def test_webhook_failure_propagates_after_status_commit(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    gateway = SpyGateway(success_rate=1.0)
    webhooks = SpyWebhooks(fail=True)

    with pytest.raises(WebhookDeliveryError):
        await handlers.process_payment(payment.id, session_factory, gateway, webhooks)

    stored = await get_payment(session_factory, payment.id)
    assert stored.status == PaymentStatus.SUCCEEDED
    assert stored.webhook_delivered_at is None


async def test_redelivery_after_status_commit_skips_charge_but_resends_webhook(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(
        session_factory,
        status=PaymentStatus.SUCCEEDED,
        processed_at=datetime.now(UTC),
    )
    gateway = SpyGateway(success_rate=0.0)
    webhooks = SpyWebhooks()

    await handlers.process_payment(payment.id, session_factory, gateway, webhooks)

    assert gateway.calls == 0
    assert [p.id for p in webhooks.sent] == [payment.id]
    stored = await get_payment(session_factory, payment.id)
    assert stored.status == PaymentStatus.SUCCEEDED
    assert stored.webhook_delivered_at is not None


async def test_lost_cas_race_continues_with_winner_status(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    webhooks = SpyWebhooks()

    class RacingGateway(SpyGateway):
        async def charge(self, payment_id: uuid.UUID) -> Any:
            async with session_factory() as session, session.begin():
                from sqlalchemy import update

                await session.execute(
                    update(Payment)
                    .where(Payment.id == payment_id)
                    .values(status=PaymentStatus.FAILED, processed_at=datetime.now(UTC))
                )
            return await super().charge(payment_id)

    await handlers.process_payment(
        payment.id, session_factory, RacingGateway(success_rate=1.0), webhooks
    )

    stored = await get_payment(session_factory, payment.id)
    assert stored.status == PaymentStatus.FAILED
    assert webhooks.sent[0].status == PaymentStatus.FAILED
    assert stored.webhook_delivered_at is not None


async def test_fully_processed_redelivery_is_noop(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(
        session_factory,
        status=PaymentStatus.SUCCEEDED,
        processed_at=datetime.now(UTC),
        webhook_delivered_at=datetime.now(UTC),
    )
    gateway = SpyGateway(success_rate=1.0)
    webhooks = SpyWebhooks()

    await handlers.process_payment(payment.id, session_factory, gateway, webhooks)

    assert gateway.calls == 0
    assert webhooks.sent == []


async def test_missing_payment_is_poison(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    with pytest.raises(RejectMessage):
        await handlers.process_payment(uuid.uuid4(), session_factory, SpyGateway(), SpyWebhooks())


async def test_transient_error_schedules_retry_with_correct_contract(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    broker = SpyBroker()
    event = make_event(payment.id)
    msg = FakeMsg()

    await handlers.handle(
        event=event,
        msg=msg,  # type: ignore[arg-type]
        broker=broker,  # type: ignore[arg-type]
        session_factory=session_factory,
        gateway=SpyGateway(success_rate=1.0),
        webhooks=SpyWebhooks(fail=True),
        settings=SETTINGS,
    )

    assert len(broker.published) == 1
    publish = broker.published[0]
    assert publish["queue"] == "payments.new.retry.1"
    assert publish["headers"] == {"x-retry-count": 1}
    assert publish["persist"] is True
    assert publish["message_id"] == msg.message_id
    assert publish["correlation_id"] == msg.correlation_id
    assert publish["timeout"] is not None


async def test_exhausted_retries_reraise_for_dlq(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    broker = SpyBroker()
    msg = FakeMsg(headers={"x-retry-count": SETTINGS.max_retries})

    with pytest.raises(WebhookDeliveryError):
        await handlers.handle(
            event=make_event(payment.id),
            msg=msg,  # type: ignore[arg-type]
            broker=broker,  # type: ignore[arg-type]
            session_factory=session_factory,
            gateway=SpyGateway(success_rate=1.0),
            webhooks=SpyWebhooks(fail=True),
            settings=SETTINGS,
        )

    assert broker.published == []


async def test_string_retry_header_is_tolerated(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    broker = SpyBroker()
    msg = FakeMsg(headers={"x-retry-count": "1"})

    await handlers.handle(
        event=make_event(payment.id),
        msg=msg,  # type: ignore[arg-type]
        broker=broker,  # type: ignore[arg-type]
        session_factory=session_factory,
        gateway=SpyGateway(success_rate=1.0),
        webhooks=SpyWebhooks(fail=True),
        settings=SETTINGS,
    )

    assert broker.published[0]["queue"] == "payments.new.retry.2"
    assert broker.published[0]["headers"] == {"x-retry-count": 2}


async def test_garbage_retry_header_is_poison(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)
    gateway = SpyGateway(success_rate=1.0)

    with pytest.raises(RejectMessage):
        await handlers.handle(
            event=make_event(payment.id),
            msg=FakeMsg(headers={"x-retry-count": "garbage"}),  # type: ignore[arg-type]
            broker=SpyBroker(),  # type: ignore[arg-type]
            session_factory=session_factory,
            gateway=gateway,
            webhooks=SpyWebhooks(),
            settings=SETTINGS,
        )

    assert gateway.calls == 0


async def test_republish_failure_propagates_to_dlq(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = await seed_payment(session_factory)

    with pytest.raises(ConnectionError):
        await handlers.handle(
            event=make_event(payment.id),
            msg=FakeMsg(),  # type: ignore[arg-type]
            broker=SpyBroker(fail=True),  # type: ignore[arg-type]
            session_factory=session_factory,
            gateway=SpyGateway(success_rate=1.0),
            webhooks=SpyWebhooks(fail=True),
            settings=SETTINGS,
        )
