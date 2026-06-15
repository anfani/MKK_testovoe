import hashlib
import json
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator

from app.enums import Currency, PaymentStatus


class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    currency: Currency
    description: str | None = Field(default=None, max_length=500)
    metadata: dict[str, Any] | None = None
    webhook_url: HttpUrl

    @field_validator("amount")
    @classmethod
    def _normalize_amount(cls, v: Decimal) -> Decimal:
        return v.quantize(Decimal("0.01"))

    @field_validator("webhook_url")
    @classmethod
    def _limit_url_length(cls, v: HttpUrl) -> HttpUrl:
        if len(str(v)) > 2048:
            raise ValueError("webhook_url must not exceed 2048 characters")
        return v

    def fingerprint(self) -> str:
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


class PaymentAcceptedResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    payment_id: uuid.UUID = Field(validation_alias="id")
    status: PaymentStatus
    created_at: datetime


class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    payment_id: uuid.UUID = Field(validation_alias="id")
    amount: Decimal
    currency: Currency
    description: str | None = None
    metadata: dict[str, Any] | None = Field(default=None, validation_alias="metadata_")
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None = None


class PaymentCreatedEvent(BaseModel):
    event_id: uuid.UUID
    event_type: Literal["payment.created"] = "payment.created"
    payment_id: uuid.UUID
    occurred_at: datetime


class WebhookPayload(BaseModel):
    payment_id: uuid.UUID
    status: Literal[PaymentStatus.SUCCEEDED, PaymentStatus.FAILED]
    amount: Decimal
    currency: Currency
    description: str | None = None
    metadata: dict[str, Any] | None = None
    created_at: datetime
    processed_at: datetime | None = None
