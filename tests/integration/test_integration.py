import asyncio
import uuid
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.broker import (
    PAYMENTS_QUEUE,
    ROUTING_KEY,
    build_broker,
    declare_topology,
    retry_queue_name,
)
from app.db import Base
from app.models import OutboxMessage, Payment
from app.outbox.relay import publish_batch
from app.schemas import PaymentCreate
from app.services.payments import create_payment
from app.settings import get_settings
from tests.conftest import payment_body

pytestmark = pytest.mark.integration


TEST_DB = "payments_test"


@pytest.fixture
async def pg_session_factory():  # type: ignore[no-untyped-def]
    base_url, _, _ = get_settings().database_url.rpartition("/")

    admin_engine = create_async_engine(f"{base_url}/postgres", isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        exists = await conn.scalar(
            sa.text("select 1 from pg_database where datname = :name"), {"name": TEST_DB}
        )
        if not exists:
            await conn.execute(sa.text(f'create database "{TEST_DB}"'))
    await admin_engine.dispose()

    engine = create_async_engine(f"{base_url}/{TEST_DB}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        await session.execute(delete(OutboxMessage))
        await session.execute(delete(Payment))
        await session.commit()
    yield factory
    await engine.dispose()


async def test_concurrent_identical_keys_create_single_payment(
    pg_session_factory: async_sessionmaker[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services import payments as payments_service

    payload = PaymentCreate.model_validate(payment_body())

    real_lookup = payments_service.get_payment_by_key
    barrier = asyncio.Barrier(10)

    async def gated_lookup(session: Any, key: str) -> Any:
        result = await real_lookup(session, key)
        if result is None:
            await barrier.wait()
        return result

    monkeypatch.setattr(payments_service, "get_payment_by_key", gated_lookup)

    async def attempt() -> uuid.UUID:
        async with pg_session_factory() as session:
            payment, _ = await create_payment(session, "race-key", payload)
            return payment.id

    ids = await asyncio.gather(*[attempt() for _ in range(10)])

    assert len(set(ids)) == 1
    async with pg_session_factory() as session:
        payments = (await session.execute(select(func.count()).select_from(Payment))).scalar_one()
        events = (
            await session.execute(select(func.count()).select_from(OutboxMessage))
        ).scalar_one()
    assert payments == 1
    assert events == 1


async def test_skip_locked_relays_do_not_double_publish(
    pg_session_factory: async_sessionmaker[Any],
) -> None:
    async with pg_session_factory() as session:
        for _ in range(6):
            pid = uuid.uuid4()
            session.add(
                OutboxMessage(
                    event_type="payment.created",
                    aggregate_id=pid,
                    payload={"event_id": str(uuid.uuid4()), "payment_id": str(pid)},
                )
            )
        await session.commit()

    published: list[str] = []

    class SlowSpyBroker:
        async def publish(self, message: Any, **kwargs: Any) -> None:
            await asyncio.sleep(0.05)
            published.append(message["event_id"])

    broker = SlowSpyBroker()
    counts = await asyncio.gather(
        publish_batch(pg_session_factory, broker, batch_size=3),  # type: ignore[arg-type]
        publish_batch(pg_session_factory, broker, batch_size=3),  # type: ignore[arg-type]
    )

    assert sum(counts) == 6
    assert len(published) == len(set(published)) == 6


async def test_rabbitmq_topology_dlx_and_retry_chain() -> None:
    broker = build_broker()
    await broker.connect()
    try:
        await declare_topology(broker)

        queue = await broker.declare_queue(PAYMENTS_QUEUE)
        from app.broker import PAYMENTS_DLQ

        dlq = await broker.declare_queue(PAYMENTS_DLQ)
        await queue.purge()
        await dlq.purge()

        marker = str(uuid.uuid4())

        await broker.publish(
            {"event_id": marker}, exchange="payments", routing_key=ROUTING_KEY, persist=True
        )
        message = await queue.get(timeout=5)
        await message.reject(requeue=False)

        dead = await dlq.get(timeout=5)
        assert marker in dead.body.decode()
        x_death = dead.headers.get("x-death")
        assert x_death, "broker-side dead-lettering должен записать x-death"
        assert x_death[0]["reason"] == "rejected"
        assert x_death[0]["queue"] == "payments.new"
        await dead.ack()

        await broker.publish(
            {"event_id": marker},
            queue=retry_queue_name(1),
            headers={"x-retry-count": 1},
            persist=True,
        )
        deadline = asyncio.get_event_loop().time() + 10
        returned = None
        while returned is None and asyncio.get_event_loop().time() < deadline:
            try:
                returned = await queue.get(timeout=1)
            except Exception:
                await asyncio.sleep(0.5)
        assert returned is not None, "сообщение не вернулось из retry-очереди"
        assert marker in returned.body.decode()
        assert returned.headers.get("x-retry-count") == 1
        await returned.ack()
    finally:
        await broker.stop()
