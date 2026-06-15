import logging
import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.enums import PaymentStatus
from app.models import OutboxMessage, Payment
from app.schemas import PaymentCreate, PaymentCreatedEvent

logger = logging.getLogger(__name__)

IDEMPOTENCY_CONSTRAINT = "uq_payments_idempotency_key"


class IdempotencyConflictError(Exception):
    pass


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    return await session.get(Payment, payment_id)


async def get_payment_by_key(session: AsyncSession, idempotency_key: str) -> Payment | None:
    result = await session.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    return result.scalar_one_or_none()


async def create_payment(
    session: AsyncSession, idempotency_key: str, payload: PaymentCreate
) -> tuple[Payment, bool]:
    request_hash = payload.fingerprint()

    existing = await get_payment_by_key(session, idempotency_key)
    if existing is not None:
        return _replay(existing, request_hash), False

    payment = Payment(
        id=uuid.uuid4(),
        amount=payload.amount,
        currency=payload.currency,
        description=payload.description,
        metadata_=payload.metadata,
        status=PaymentStatus.PENDING,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        webhook_url=str(payload.webhook_url),
    )
    event = PaymentCreatedEvent(
        event_id=uuid.uuid4(), payment_id=payment.id, occurred_at=datetime.now(UTC)
    )
    session.add(payment)
    session.add(
        OutboxMessage(
            event_type=event.event_type,
            aggregate_id=payment.id,
            payload=event.model_dump(mode="json"),
        )
    )
    try:
        await session.commit()
    except IntegrityError as exc:
        if not _is_idempotency_violation(exc):
            raise
        await session.rollback()
        existing = await get_payment_by_key(session, idempotency_key)
        if existing is None:
            raise RuntimeError("payment disappeared after idempotency unique violation") from exc
        return _replay(existing, request_hash), False
    logger.info("event=payment_accepted payment_id=%s", payment.id)
    return payment, True


def _replay(existing: Payment, request_hash: str) -> Payment:
    if existing.request_hash != request_hash:
        raise IdempotencyConflictError
    return existing


def _is_idempotency_violation(exc: IntegrityError) -> bool:
    cause = exc.orig.__cause__ if exc.orig is not None else None
    constraint = getattr(cause, "constraint_name", None)
    if constraint is not None:
        return bool(constraint == IDEMPOTENCY_CONSTRAINT)
    return "idempotency_key" in str(exc.orig)
