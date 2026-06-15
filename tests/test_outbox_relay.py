import uuid
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.enums import OutboxStatus
from app.models import OutboxMessage
from app.outbox.relay import publish_batch


class SpyBroker:
    def __init__(self, fail_on_call: int | None = None) -> None:
        self.published: list[dict[str, Any]] = []
        self._fail_on_call = fail_on_call

    async def publish(self, message: Any, **kwargs: Any) -> None:
        if self._fail_on_call is not None and len(self.published) + 1 == self._fail_on_call:
            raise ConnectionError("broker is down")
        self.published.append({"message": message, **kwargs})


def outbox_row() -> OutboxMessage:
    payment_id = uuid.uuid4()
    return OutboxMessage(
        event_type="payment.created",
        aggregate_id=payment_id,
        payload={"event_id": str(uuid.uuid4()), "payment_id": str(payment_id)},
    )


async def _seed(session_factory: async_sessionmaker[AsyncSession], count: int) -> None:
    async with session_factory() as session:
        for _ in range(count):
            session.add(outbox_row())
        await session.commit()


async def test_publish_batch_marks_rows_published(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seed(session_factory, 3)
    broker = SpyBroker()

    published = await publish_batch(session_factory, broker, batch_size=10)  # type: ignore[arg-type]

    assert published == 3
    assert len(broker.published) == 3
    first = broker.published[0]
    assert first["persist"] is True
    assert first["routing_key"] == "payments.new"
    assert first["message_id"] == first["message"]["event_id"]
    assert first["correlation_id"] == first["message"]["payment_id"]
    assert first["timeout"] is not None

    async with session_factory() as session:
        rows = (await session.execute(select(OutboxMessage))).scalars().all()
    assert all(row.status == OutboxStatus.PUBLISHED for row in rows)
    assert all(row.published_at is not None for row in rows)


async def test_publish_batch_respects_batch_size(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seed(session_factory, 5)
    broker = SpyBroker()

    assert await publish_batch(session_factory, broker, batch_size=2) == 2  # type: ignore[arg-type]
    assert await publish_batch(session_factory, broker, batch_size=2) == 2  # type: ignore[arg-type]
    assert await publish_batch(session_factory, broker, batch_size=2) == 1  # type: ignore[arg-type]
    assert await publish_batch(session_factory, broker, batch_size=2) == 0  # type: ignore[arg-type]


async def test_publish_failure_keeps_batch_pending(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seed(session_factory, 3)
    broker = SpyBroker(fail_on_call=2)

    with pytest.raises(ConnectionError):
        await publish_batch(session_factory, broker, batch_size=10)  # type: ignore[arg-type]

    async with session_factory() as session:
        rows = (await session.execute(select(OutboxMessage))).scalars().all()
    assert all(row.status == OutboxStatus.PENDING for row in rows)
    assert all(row.published_at is None for row in rows)

    healthy = SpyBroker()
    assert await publish_batch(session_factory, healthy, batch_size=10) == 3  # type: ignore[arg-type]
