import logging
import uuid
from datetime import UTC, datetime
from typing import Any, cast

from faststream.exceptions import AckMessage, NackMessage, RejectMessage
from faststream.rabbit import RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from sqlalchemy import CursorResult, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.broker import retry_queue_name
from app.enums import GatewayOutcome, PaymentStatus
from app.models import Payment
from app.schemas import PaymentCreatedEvent
from app.services.gateway import GatewayEmulator
from app.settings import Settings

from .webhooks import WebhookSender

logger = logging.getLogger(__name__)

RETRY_COUNT_HEADER = "x-retry-count"
RETRY_PUBLISH_TIMEOUT = 5.0


async def handle(
    event: PaymentCreatedEvent,
    msg: RabbitMessage,
    broker: RabbitBroker,
    session_factory: async_sessionmaker[AsyncSession],
    gateway: GatewayEmulator,
    webhooks: WebhookSender,
    settings: Settings,
) -> None:
    retries_done = _parse_retry_count(msg, event.payment_id)
    try:
        await process_payment(event.payment_id, session_factory, gateway, webhooks)
    except (AckMessage, NackMessage, RejectMessage):
        raise
    except Exception as exc:
        await _retry_or_reject(broker, event, msg, retries_done, settings, exc)


def _parse_retry_count(msg: RabbitMessage, payment_id: uuid.UUID) -> int:
    raw = msg.headers.get(RETRY_COUNT_HEADER, 0)
    try:
        return int(raw)
    except (TypeError, ValueError):
        logger.error(
            "event=poison_message payment_id=%s reason=bad_retry_header value=%r",
            payment_id,
            raw,
        )
        raise RejectMessage from None


async def process_payment(
    payment_id: uuid.UUID,
    session_factory: async_sessionmaker[AsyncSession],
    gateway: GatewayEmulator,
    webhooks: WebhookSender,
) -> None:
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)

    if payment is None:
        logger.error("event=poison_message payment_id=%s reason=payment_not_found", payment_id)
        raise RejectMessage

    if payment.status == PaymentStatus.PENDING:
        outcome = await gateway.charge(payment.id)
        payment = await _finalize(session_factory, payment_id, outcome)
    else:
        logger.info(
            "event=skip_charge payment_id=%s status=%s reason=already_terminal",
            payment_id,
            payment.status,
        )

    if payment.webhook_delivered_at is None:
        await webhooks.send(payment)
        await _mark_webhook_delivered(session_factory, payment_id)
    else:
        logger.info("event=skip_webhook payment_id=%s reason=already_delivered", payment_id)


async def _finalize(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: uuid.UUID,
    outcome: GatewayOutcome,
) -> Payment:
    new_status = (
        PaymentStatus.SUCCEEDED if outcome == GatewayOutcome.SUCCEEDED else PaymentStatus.FAILED
    )
    async with session_factory() as session, session.begin():
        result = cast(
            CursorResult[Any],
            await session.execute(
                update(Payment)
                .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
                .values(status=new_status, processed_at=datetime.now(UTC))
            ),
        )
        status_updated = result.rowcount == 1
    if status_updated:
        logger.info("event=status_committed payment_id=%s status=%s", payment_id, new_status)
    else:
        logger.info("event=skipped_duplicate_finalize payment_id=%s", payment_id)
    async with session_factory() as session:
        fresh = await session.get(Payment, payment_id)
    if fresh is None:
        raise RuntimeError(f"payment {payment_id} disappeared after finalize")
    return fresh


async def _mark_webhook_delivered(
    session_factory: async_sessionmaker[AsyncSession], payment_id: uuid.UUID
) -> None:
    async with session_factory() as session, session.begin():
        await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.webhook_delivered_at.is_(None))
            .values(webhook_delivered_at=datetime.now(UTC))
        )


async def _retry_or_reject(
    broker: RabbitBroker,
    event: PaymentCreatedEvent,
    msg: RabbitMessage,
    retries_done: int,
    settings: Settings,
    exc: Exception,
) -> None:
    if retries_done >= settings.max_retries:
        logger.error(
            "event=sent_to_dlq payment_id=%s retries=%d error=%r",
            event.payment_id,
            retries_done,
            exc,
        )
        raise exc

    next_retry = retries_done + 1
    logger.warning(
        "event=retry_scheduled payment_id=%s retry=%d/%d delay=%ds error=%r",
        event.payment_id,
        next_retry,
        settings.max_retries,
        settings.retry_delays_seconds[retries_done],
        exc,
    )
    await broker.publish(
        event,
        queue=retry_queue_name(next_retry),
        headers={RETRY_COUNT_HEADER: next_retry},
        message_id=msg.message_id,
        correlation_id=msg.correlation_id,
        persist=True,
        timeout=RETRY_PUBLISH_TIMEOUT,
    )
