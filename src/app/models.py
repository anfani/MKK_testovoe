import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base
from app.enums import Currency, OutboxStatus, PaymentStatus

JSONVariant = sa.JSON().with_variant(JSONB(), "postgresql")


def _str_enum(enum_cls: type, length: int) -> sa.Enum:
    return sa.Enum(
        enum_cls,
        native_enum=False,
        length=length,
        create_constraint=True,
        validate_strings=True,
        values_callable=lambda e: [m.value for m in e],
    )


class Payment(Base):
    __tablename__ = "payments"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    amount: Mapped[Decimal] = mapped_column(sa.Numeric(12, 2), nullable=False)
    currency: Mapped[Currency] = mapped_column(_str_enum(Currency, 3), nullable=False)
    description: Mapped[str | None] = mapped_column(sa.String(500))
    metadata_: Mapped[dict[str, Any] | None] = mapped_column("metadata", JSONVariant)
    status: Mapped[PaymentStatus] = mapped_column(
        _str_enum(PaymentStatus, 20),
        default=PaymentStatus.PENDING,
        server_default=sa.text("'pending'"),
        nullable=False,
    )
    idempotency_key: Mapped[str] = mapped_column(sa.String(255), unique=True, nullable=False)
    request_hash: Mapped[str] = mapped_column(sa.String(64), nullable=False)
    webhook_url: Mapped[str] = mapped_column(sa.String(2048), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False
    )
    processed_at: Mapped[datetime | None] = mapped_column(sa.TIMESTAMP(timezone=True))
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(sa.TIMESTAMP(timezone=True))

    __table_args__ = (sa.CheckConstraint("amount > 0", name="amount_positive"),)


class OutboxMessage(Base):
    __tablename__ = "outbox"

    id: Mapped[int] = mapped_column(
        sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
        sa.Identity(),
        primary_key=True,
    )
    event_type: Mapped[str] = mapped_column(sa.String(100), nullable=False)
    aggregate_id: Mapped[uuid.UUID] = mapped_column(nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONVariant, nullable=False)
    status: Mapped[OutboxStatus] = mapped_column(
        _str_enum(OutboxStatus, 16),
        default=OutboxStatus.PENDING,
        server_default=sa.text("'pending'"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(sa.TIMESTAMP(timezone=True))

    __table_args__ = (
        sa.Index("ix_outbox_pending", "id", postgresql_where=sa.text("status = 'pending'")),
    )
