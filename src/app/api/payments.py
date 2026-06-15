import uuid
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Security, status

from app.api.deps import SessionDep, require_api_key
from app.schemas import PaymentAcceptedResponse, PaymentCreate, PaymentResponse
from app.services import payments as payments_service
from app.services.payments import IdempotencyConflictError

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Security(require_api_key)],
)

IdempotencyKeyHeader = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)]


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAcceptedResponse,
    responses={
        status.HTTP_202_ACCEPTED: {
            "description": "Принято в обработку (или идемпотентный replay той же заявки)",
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Ошибка валидации или Idempotency-Key занят другим телом запроса",
        },
    },
)
async def create_payment(
    body: PaymentCreate,
    idempotency_key: IdempotencyKeyHeader,
    session: SessionDep,
) -> PaymentAcceptedResponse:
    try:
        payment, _created = await payments_service.create_payment(session, idempotency_key, body)
    except IdempotencyConflictError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Idempotency-Key already used with a different request payload",
        ) from None
    return PaymentAcceptedResponse.model_validate(payment)


@router.get("/{payment_id}", response_model=PaymentResponse)
async def get_payment(payment_id: uuid.UUID, session: SessionDep) -> PaymentResponse:
    payment = await payments_service.get_payment(session, payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return PaymentResponse.model_validate(payment)
