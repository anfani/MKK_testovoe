import logging

import httpx

from app.models import Payment
from app.schemas import WebhookPayload

logger = logging.getLogger(__name__)


class WebhookDeliveryError(Exception):
    pass


class WebhookSender:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def send(self, payment: Payment) -> None:
        payload = WebhookPayload(
            payment_id=payment.id,
            status=payment.status,  # type: ignore[arg-type]
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata_,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
        try:
            response = await self._client.post(
                payment.webhook_url, json=payload.model_dump(mode="json")
            )
        except httpx.HTTPError as exc:
            raise WebhookDeliveryError(f"transport error: {exc!r}") from exc
        if not response.is_success:
            raise WebhookDeliveryError(f"unexpected response status {response.status_code}")
        logger.info(
            "event=webhook_sent payment_id=%s status=%s code=%d",
            payment.id,
            payment.status,
            response.status_code,
        )
