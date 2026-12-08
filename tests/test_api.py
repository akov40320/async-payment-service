from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from payment_service.api import create_app
from payment_service.config import Settings
from payment_service.repositories.payments import IdempotencyConflict
from payment_service.services import PaymentService

KEY = "test-secret-key-123456"
BODY = {"amount": "12.30", "currency": "RUB", "description": "Order 1",
        "metadata": {"order": 1}, "webhook_url": "https://example.com/hook"}
HEADERS = {"X-API-Key": KEY, "Idempotency-Key": "order-1"}


class MemoryRepository:
    def __init__(self):
        self.payments = {}

    async def create(self, data, key, fingerprint):
        if key in self.payments:
            payment = self.payments[key]
            if payment.request_hash != fingerprint:
                raise IdempotencyConflict
            return payment
        payment = SimpleNamespace(
            id=uuid4(), status="pending", amount=data.amount, currency=data.currency,
            description=data.description, metadata_json=data.metadata, webhook_url=str(data.webhook_url),
            idempotency_key=key, request_hash=fingerprint, created_at=datetime.now(UTC), processed_at=None,
        )
        self.payments[key] = payment
        return payment

    async def get(self, payment_id):
        return next((p for p in self.payments.values() if p.id == payment_id), None)


@pytest.fixture
def client():
    with TestClient(create_app(Settings(api_key=KEY), PaymentService(MemoryRepository()))) as client:
        yield client


def test_create_read_and_idempotency(client):
    first = client.post("/api/v1/payments", json=BODY, headers=HEADERS)
    assert first.status_code == 202
    assert first.json()["status"] == "pending"
    second = client.post("/api/v1/payments", json={**BODY, "amount": "12.3"}, headers=HEADERS)
    assert second.status_code == 202 and first.json() == second.json()
    result = client.get(f"/api/v1/payments/{first.json()['payment_id']}", headers=HEADERS)
    assert result.status_code == 200
    assert result.json()["amount"] == "12.30"
    assert result.json()["metadata"] == {"order": 1}
    assert "request_hash" not in result.json()
    conflict = client.post("/api/v1/payments", json={**BODY, "amount": "1.00"}, headers=HEADERS)
    assert conflict.status_code == 409


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong"}])
def test_auth(client, headers):
    assert client.get(f"/api/v1/payments/{uuid4()}", headers=headers).status_code == 401
    assert client.post("/api/v1/payments", json=BODY, headers=headers).status_code == 401
    assert client.get("/health", headers=headers).status_code == 401


@pytest.mark.parametrize("change", [{"amount": "0"}, {"amount": "1.001"}, {"currency": "GBP"},
                                    {"webhook_url": "file:///etc/passwd"}, {"amount": "NaN"}])
def test_validation(client, change):
    assert client.post("/api/v1/payments", json={**BODY, **change}, headers=HEADERS).status_code == 422


def test_missing_key_and_missing_payment(client):
    assert client.post("/api/v1/payments", json=BODY, headers={"X-API-Key": KEY}).status_code == 422
    assert client.get(f"/api/v1/payments/{uuid4()}", headers=HEADERS).status_code == 404


@pytest.mark.parametrize("change", [
    {"description": "a\x00b"}, {"metadata": {"k": "a\x00b"}},
    {"metadata": {"k\x00": "v"}}, {"metadata": {"k": "x" * 70000}},
    {"webhook_url": "https://user:pass@example.com/hook"},
    {"webhook_url": "https://example.com/hook#fragment"},
    {"amount": "10000000000000000.00"},
])
def test_reject_values_that_cannot_be_persisted(client, change):
    assert client.post("/api/v1/payments", json={**BODY, **change}, headers=HEADERS).status_code == 422


def test_nonfinite_json_does_not_crash_error_handler(client):
    import json
    response = client.post("/api/v1/payments", content=json.dumps({**BODY, "metadata": {"x": float("nan")}}),
                           headers={**HEADERS, "Content-Type": "application/json"})
    assert response.status_code == 422


def test_invalid_unicode_does_not_crash_error_handler(client):
    import json
    response = client.post("/api/v1/payments", content=json.dumps({**BODY, "description": "\ud800"}),
                           headers={**HEADERS, "Content-Type": "application/json"})
    assert response.status_code == 422


def test_large_body_rejected(client):
    response = client.post("/api/v1/payments", content=b"x" * (256 * 1024 + 1), headers=HEADERS)
    assert response.status_code == 413


def test_db_error_returns_retryable_status():
    from unittest.mock import AsyncMock
    from sqlalchemy.exc import OperationalError
    repo = AsyncMock()
    repo.create.side_effect = OperationalError(None, None, OSError("DB down"))
    with TestClient(create_app(Settings(api_key=KEY), PaymentService(repo))) as client:
        response = client.post("/api/v1/payments", json=BODY, headers=HEADERS)
        assert response.status_code == 503 and response.headers["Retry-After"] == "1"


def test_large_chunked_body_rejected(client):
    def chunks():
        for _ in range(5):
            yield b"x" * (64 * 1024)
    assert client.post("/api/v1/payments", content=chunks(), headers=HEADERS).status_code == 413
