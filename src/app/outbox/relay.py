import asyncio
import contextlib
import logging
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.broker import PAYMENTS_EXCHANGE, ROUTING_KEY
from app.enums import OutboxStatus
from app.models import OutboxMessage
from app.settings import Settings

logger = logging.getLogger(__name__)

ERROR_RETRY_SECONDS = 5.0
PUBLISH_TIMEOUT_SECONDS = 5.0


async def publish_batch(
    session_factory: async_sessionmaker[AsyncSession],
    broker: RabbitBroker,
    batch_size: int,
) -> int:
    async with session_factory() as session, session.begin():
        rows = (
            (
                await session.execute(
                    select(OutboxMessage)
                    .where(OutboxMessage.status == OutboxStatus.PENDING)
                    .order_by(OutboxMessage.id)
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        for row in rows:
            await broker.publish(
                row.payload,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=ROUTING_KEY,
                persist=True,
                message_id=str(row.payload["event_id"]),
                correlation_id=str(row.aggregate_id),
                timeout=PUBLISH_TIMEOUT_SECONDS,
            )
            row.status = OutboxStatus.PUBLISHED
            row.published_at = datetime.now(UTC)
        return len(rows)


async def relay_loop(
    session_factory: async_sessionmaker[AsyncSession],
    broker: RabbitBroker,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    logger.info("event=outbox_relay_started")
    while not stop_event.is_set():
        delay = settings.outbox_poll_interval_seconds
        try:
            published = await publish_batch(session_factory, broker, settings.outbox_batch_size)
            if published:
                logger.info("event=outbox_published count=%d", published)
            if published == settings.outbox_batch_size:
                continue
        except Exception:
            logger.exception("event=outbox_relay_error")
            delay = ERROR_RETRY_SECONDS
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
    logger.info("event=outbox_relay_stopped")
