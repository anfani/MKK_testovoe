import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import OutboxMessage, Payment
from app.schemas import PaymentCreate, PaymentCreatedEvent
from app.services.payments import IdempotencyConflictError, create_payment
from tests.conftest import payment_body


async def _count(session: AsyncSession, model: type) -> int:
    return (await session.execute(select(func.count()).select_from(model))).scalar_one()


async def test_replay_returns_same_payment(
    client: httpx.AsyncClient,
    auth_headers: dict[str, str],
    session: AsyncSession,
) -> None:
    headers = {**auth_headers, "Idempotency-Key": "replay-key"}
    first = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    second = await client.post("/api/v1/payments", json=payment_body(), headers=headers)

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["payment_id"] == second.json()["payment_id"]

    assert await _count(session, Payment) == 1
    assert await _count(session, OutboxMessage) == 1


async def test_amount_normalization_gives_same_fingerprint(
    client: httpx.AsyncClient,
    auth_headers: dict[str, str],
    session: AsyncSession,
) -> None:
    headers = {**auth_headers, "Idempotency-Key": "normalize-key"}
    first = await client.post("/api/v1/payments", json=payment_body(amount="10.5"), headers=headers)
    second = await client.post(
        "/api/v1/payments", json=payment_body(amount="10.50"), headers=headers
    )
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["payment_id"] == second.json()["payment_id"]
    assert await _count(session, Payment) == 1


async def test_same_key_different_body_conflicts(
    client: httpx.AsyncClient,
    auth_headers: dict[str, str],
    session: AsyncSession,
) -> None:
    headers = {**auth_headers, "Idempotency-Key": "conflict-key"}
    first = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    second = await client.post(
        "/api/v1/payments", json=payment_body(amount="99.00"), headers=headers
    )
    assert first.status_code == 202
    assert second.status_code == 422
    assert "Idempotency-Key" in second.json()["detail"]
    assert await _count(session, Payment) == 1
    assert await _count(session, OutboxMessage) == 1


async def test_unique_violation_race_returns_existing(
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services import payments as payments_service

    payload = PaymentCreate.model_validate(payment_body())

    async with session_factory() as winner_session:
        winner, created = await create_payment(winner_session, "race-key", payload)
        assert created is True

    real_lookup = payments_service.get_payment_by_key
    calls = {"count": 0}

    async def racing_lookup(session: AsyncSession, key: str) -> Payment | None:
        calls["count"] += 1
        if calls["count"] == 1:
            return None
        return await real_lookup(session, key)

    monkeypatch.setattr(payments_service, "get_payment_by_key", racing_lookup)

    async with session_factory() as loser_session:
        loser, created = await create_payment(loser_session, "race-key", payload)
        assert created is False
        assert loser.id == winner.id
        assert calls["count"] == 2

    calls["count"] = 0
    other = PaymentCreate.model_validate(payment_body(amount="77.00"))
    async with session_factory() as loser_session:
        with pytest.raises(IdempotencyConflictError):
            await create_payment(loser_session, "race-key", other)


async def test_outbox_payload_is_publishable_event(
    client: httpx.AsyncClient,
    auth_headers: dict[str, str],
    session: AsyncSession,
) -> None:
    headers = {**auth_headers, "Idempotency-Key": "outbox-key"}
    response = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    payment_id = response.json()["payment_id"]

    outbox = (await session.execute(select(OutboxMessage))).scalar_one()
    assert outbox.event_type == "payment.created"
    assert str(outbox.aggregate_id) == payment_id
    assert outbox.status == "pending"
    event = PaymentCreatedEvent.model_validate(outbox.payload)
    assert str(event.payment_id) == payment_id
    assert event.event_type == "payment.created"
