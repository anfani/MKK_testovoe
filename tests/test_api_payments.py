import uuid

import httpx

from tests.conftest import payment_body

POST_HEADERS = {"Idempotency-Key": "key-1"}


async def test_post_requires_api_key(client: httpx.AsyncClient) -> None:
    response = await client.post("/api/v1/payments", json=payment_body(), headers=POST_HEADERS)
    assert response.status_code == 401


async def test_get_requires_api_key(client: httpx.AsyncClient) -> None:
    response = await client.get(f"/api/v1/payments/{uuid.uuid4()}")
    assert response.status_code == 401


async def test_post_rejects_wrong_api_key(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/api/v1/payments",
        json=payment_body(),
        headers={**POST_HEADERS, "X-API-Key": "wrong"},
    )
    assert response.status_code == 401


async def test_post_requires_idempotency_key(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    response = await client.post("/api/v1/payments", json=payment_body(), headers=auth_headers)
    assert response.status_code == 422


async def test_post_rejects_oversize_idempotency_key(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    headers = {**auth_headers, "Idempotency-Key": "x" * 256}
    response = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    assert response.status_code == 422


async def test_post_creates_payment(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    headers = {**auth_headers, **POST_HEADERS}
    response = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    assert response.status_code == 202
    data = response.json()
    assert set(data) == {"payment_id", "status", "created_at"}
    assert data["status"] == "pending"
    uuid.UUID(data["payment_id"])


async def test_post_validates_body(client: httpx.AsyncClient, auth_headers: dict[str, str]) -> None:
    headers = {**auth_headers, **POST_HEADERS}
    for bad in (
        payment_body(amount="-1"),
        payment_body(amount="0"),
        payment_body(currency="GBP"),
        payment_body(webhook_url="not-a-url"),
        payment_body(webhook_url="http://receiver.example/" + "x" * 2030),
        payment_body(unknown_field=1),
    ):
        response = await client.post("/api/v1/payments", json=bad, headers=headers)
        assert response.status_code == 422, bad


async def test_get_returns_payment_details(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    headers = {**auth_headers, **POST_HEADERS}
    created = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    payment_id = created.json()["payment_id"]

    response = await client.get(f"/api/v1/payments/{payment_id}", headers=auth_headers)
    assert response.status_code == 200
    data = response.json()
    assert data["payment_id"] == payment_id
    assert data["amount"] == "10.50"
    assert data["currency"] == "USD"
    assert data["description"] == "test payment"
    assert data["metadata"] == {"order_id": 42}
    assert data["status"] == "pending"
    assert data["idempotency_key"] == "key-1"
    assert data["webhook_url"] == "http://receiver.example/webhook"
    assert data["processed_at"] is None
    assert "request_hash" not in data
    assert "webhook_delivered_at" not in data


async def test_get_404_for_unknown_payment(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    response = await client.get(f"/api/v1/payments/{uuid.uuid4()}", headers=auth_headers)
    assert response.status_code == 404
    assert response.json() == {"detail": "Payment not found"}


async def test_get_422_for_malformed_uuid(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    response = await client.get("/api/v1/payments/not-a-uuid", headers=auth_headers)
    assert response.status_code == 422


async def test_health_is_open(client: httpx.AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
