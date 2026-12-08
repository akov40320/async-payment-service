"""Exercise the transition logic without a database; SQL locking is tested separately."""
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from payment_service.models import OutboxEvent, Payment, Status, WebhookDelivery
from payment_service.queues import DLQ, RETRY_QUEUES
from payment_service.repositories.payments import PaymentRepository


@pytest.mark.parametrize("attempt,queue,terminal", [
    (1, RETRY_QUEUES[0], False), (2, RETRY_QUEUES[1], False), (3, DLQ, True),
])
def test_failure_transition_writes_durable_next_step(attempt, queue, terminal):
    now = datetime.now(UTC)
    payment = Payment(id=uuid4(), status="pending", amount=Decimal("12.50"),
                      currency="RUB", webhook_url="https://example.com/",
                      processing_attempts=attempt, processing_token=uuid4(), processing_until=now)
    session = MagicMock()
    result = PaymentRepository(None)._fail_attempt(session, payment, now, "gateway_error")
    assert result is terminal
    assert payment.processing_token is None and payment.processing_until is None
    assert payment.processing_attempts == attempt
    rows = [call.args[0] for call in session.add.call_args_list]
    event, = [row for row in rows if isinstance(row, OutboxEvent)]
    assert event.queue == queue and event.payment_id == payment.id
    assert event.payload["attempt"] == min(attempt + 1, 3)
    assert payment.status == ("failed" if terminal else "pending")
    if terminal:
        delivery, = [row for row in rows if isinstance(row, WebhookDelivery)]
        assert delivery.payload["status"] == "failed" and payment.processed_at == now
        assert event.payload["error"] == "gateway_error"
    else:
        assert len(rows) == 1 and payment.processed_at is None


@pytest.mark.parametrize("status", [Status.SUCCEEDED, Status.FAILED])
def test_terminal_business_result_creates_one_webhook_and_no_retry(status):
    now = datetime.now(UTC)
    payment = Payment(id=uuid4(), status="pending", amount=Decimal("12.50"), currency="RUB",
                      webhook_url="https://example.com/", processing_attempts=1,
                      processing_token=uuid4(), processing_until=now)
    session = MagicMock()
    PaymentRepository._finish(session, payment, status, now)
    assert payment.status == status and payment.processed_at == now
    assert payment.processing_token is None and payment.processing_until is None
    assert session.add.call_count == 1
    delivery = session.add.call_args.args[0]
    assert isinstance(delivery, WebhookDelivery)
    assert delivery.payment_id == payment.id and delivery.payload["amount"] == "12.50"
