import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from payment_service.models import Status
from payment_service.queues import DLQ, PAYMENTS_QUEUE, RETRY_QUEUES
from payment_service.repositories.outbox import OutboxItem
from payment_service.repositories.payments import Claim, PaymentNotFound
from payment_service.repositories.webhooks import WebhookItem
from payment_service.schemas import PaymentCreate
from payment_service.services import (
    OutboxPublisher, PaymentConsumer, PaymentProcessor, WebhookSender, fingerprint,
)


def test_fingerprint_canonical_amount_and_metadata():
    data = {"amount": "10.00", "currency": "USD", "description": "test",
            "metadata": {"x": 1, "y": 2}, "webhook_url": "https://example.com"}
    a = PaymentCreate.model_validate(data)
    b = PaymentCreate.model_validate({**data, "amount": 10, "metadata": {"y": 2, "x": 1}})
    assert fingerprint(a) == fingerprint(b)


@pytest.mark.parametrize("status", [Status.SUCCEEDED, Status.FAILED])
async def test_payment_processing(status):
    repo = AsyncMock()
    token, payment_id = uuid4(), uuid4()
    repo.claim.return_value = Claim("claimed", token)
    repo.complete.return_value = True

    async def gateway():
        repo.claim.assert_awaited_once_with(payment_id, 1)
        repo.complete.assert_not_awaited()
        return status

    assert await PaymentProcessor(repo, gateway).process(payment_id)
    repo.complete.assert_awaited_once_with(payment_id, token, status)
    repo.fail.assert_not_awaited()


async def test_duplicate_payment_does_not_wait_or_invoke_gateway():
    repo, gateway = AsyncMock(), AsyncMock()
    repo.claim.return_value = Claim("ignored")
    assert not await asyncio.wait_for(PaymentProcessor(repo, gateway).process(uuid4()), 0.1)
    gateway.assert_not_awaited()


@pytest.mark.parametrize("attempt,terminal", [(1, False), (2, False), (3, True)])
async def test_gateway_exception_persists_retry_or_terminal(attempt, terminal):
    repo = AsyncMock()
    token, payment_id = uuid4(), uuid4()
    repo.claim.return_value = Claim("claimed", token)
    repo.fail.return_value = terminal
    gateway = AsyncMock(side_effect=RuntimeError("gateway unavailable"))
    assert await PaymentProcessor(repo, gateway).process(payment_id, attempt) is terminal
    repo.fail.assert_awaited_once_with(payment_id, token, "gateway_error")
    repo.complete.assert_not_awaited()


async def test_gateway_timeout_persists_failure(monkeypatch):
    monkeypatch.setattr("payment_service.services.GATEWAY_TIMEOUT", 0.01)
    repo = AsyncMock()
    token, payment_id = uuid4(), uuid4()
    repo.claim.return_value = Claim("claimed", token)
    repo.fail.return_value = False

    async def stuck_gateway():
        await asyncio.sleep(10)

    assert not await PaymentProcessor(repo, stuck_gateway).process(payment_id)
    repo.fail.assert_awaited_once_with(payment_id, token, "gateway_error")


async def test_db_commit_error_is_not_treated_as_gateway_failure():
    repo = AsyncMock()
    repo.claim.return_value = Claim("claimed", uuid4())
    repo.complete.side_effect = RuntimeError("DB connection lost during commit")
    gateway = AsyncMock(return_value=Status.SUCCEEDED)
    with pytest.raises(RuntimeError, match="DB connection lost"):
        await PaymentProcessor(repo, gateway).process(uuid4())
    repo.fail.assert_not_awaited()


async def test_cancellation_keeps_lease_for_recovery():
    repo = AsyncMock()
    repo.claim.return_value = Claim("claimed", uuid4())
    gateway = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await PaymentProcessor(repo, gateway).process(uuid4())
    repo.complete.assert_not_awaited()
    repo.fail.assert_not_awaited()


@pytest.mark.parametrize("confirmed", [True, False])
@pytest.mark.parametrize("queue", [PAYMENTS_QUEUE, *RETRY_QUEUES, DLQ])
async def test_outbox_marks_only_confirmed_messages(confirmed, queue):
    repo, publisher = AsyncMock(), AsyncMock()
    item = OutboxItem(uuid4(), uuid4(), {"payment_id": str(uuid4()), "attempt": 1}, 1, queue)
    repo.claim.return_value = [item]
    if not confirmed:
        publisher.publish.side_effect = RuntimeError("unroutable")
    assert await OutboxPublisher(repo, publisher).run_batch() == 1
    publisher.publish.assert_awaited_once_with(item.payload, queue, message_id=str(item.id))
    repo.finish.assert_awaited_once_with(item, published=confirmed)


async def test_outbox_one_db_failure_does_not_cancel_other_publications():
    repo, publisher = AsyncMock(), AsyncMock()
    items = [OutboxItem(uuid4(), uuid4(), {}, 1, PAYMENTS_QUEUE) for _ in range(3)]
    repo.claim.return_value = items
    repo.finish.side_effect = [RuntimeError("DB unavailable"), None, None]
    assert await OutboxPublisher(repo, publisher).run_batch() == 3
    assert publisher.publish.await_count == repo.finish.await_count == 3


async def test_database_failure_nacks_without_consuming_an_attempt():
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    processor.process.side_effect = RuntimeError("database failure")
    with pytest.raises(RuntimeError, match="database failure"):
        await PaymentConsumer(processor, webhooks, publisher).handle({"payment_id": str(uuid4())})
    publisher.publish.assert_not_awaited()
    webhooks.deliver_one.assert_not_awaited()


@pytest.mark.parametrize("payload", [b"not json", b'{"attempt":3}', {"attempt": 4}, None])
async def test_invalid_event_goes_to_dlq(payload):
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    await PaymentConsumer(processor, webhooks, publisher).handle(payload)
    publisher.publish.assert_awaited_once_with({"error": "invalid_event"}, DLQ)
    processor.process.assert_not_awaited()


async def test_unknown_payment_goes_to_dlq():
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    processor.process.side_effect = PaymentNotFound
    payment_id = uuid4()
    await PaymentConsumer(processor, webhooks, publisher).handle({"payment_id": str(payment_id)})
    publisher.publish.assert_awaited_once_with({"payment_id": str(payment_id), "attempt": 1,
                                               "error": "unknown_payment"}, DLQ)


async def test_failed_dlq_publish_propagates_for_nack():
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    publisher.publish.side_effect = RuntimeError("rabbit unavailable")
    with pytest.raises(RuntimeError, match="rabbit unavailable"):
        await PaymentConsumer(processor, webhooks, publisher).handle(b"bad JSON")


@pytest.mark.parametrize("completed", [True, False])
async def test_consumer_only_immediately_delivers_new_result(completed):
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    processor.process.return_value = completed
    payment_id = uuid4()
    await PaymentConsumer(processor, webhooks, publisher).handle({"payment_id": str(payment_id)})
    processor.process.assert_awaited_once_with(payment_id, 1)
    assert webhooks.deliver_one.await_count == int(completed)
    publisher.publish.assert_not_awaited()


async def test_webhook_exception_does_not_retry_payment():
    processor, webhooks, publisher = AsyncMock(), AsyncMock(), AsyncMock()
    processor.process.return_value = True
    webhooks.deliver_one.side_effect = RuntimeError("DB disconnected")
    await PaymentConsumer(processor, webhooks, publisher).handle({"payment_id": str(uuid4())})
    publisher.publish.assert_not_awaited()


@pytest.mark.parametrize("code,error", [(204, None), (503, "HTTP 503"), (302, "HTTP 302")])
async def test_webhook_http_status_and_stable_event_id(code, error, monkeypatch):
    repo = AsyncMock()
    item = WebhookItem(uuid4(), uuid4(), "https://example.com/hook", {"status": "failed"}, 2)
    repo.claim.return_value = item
    monkeypatch.setattr("payment_service.services.resolve_target", AsyncMock(return_value=(
        httpx.URL("https://93.184.216.34/hook"), "example.com", "example.com"
    )))

    def reply(request):
        assert request.headers["X-Webhook-Event-Id"] == str(item.id)
        assert request.headers["Host"] == "example.com"
        assert request.extensions["sni_hostname"] == "example.com"
        assert request.url.host == "93.184.216.34"
        return httpx.Response(code, headers={"Location": "http://127.0.0.1/"})

    factory = lambda: httpx.AsyncClient(transport=httpx.MockTransport(reply), follow_redirects=True)
    assert await WebhookSender(repo, factory).deliver_one()
    repo.finish.assert_awaited_once_with(item, error)


async def test_webhook_does_not_hold_payment_consumer_when_http_slots_busy():
    repo = AsyncMock()
    sender = WebhookSender(repo, concurrency=1)
    async with sender.slots:
        assert not await asyncio.wait_for(sender.deliver_one(uuid4()), 0.1)
    repo.claim.assert_not_awaited()


async def test_webhook_deadline_includes_dns(monkeypatch):
    repo = AsyncMock()
    item = WebhookItem(uuid4(), uuid4(), "https://example.com/hook", {}, 1)
    repo.claim.return_value = item
    monkeypatch.setattr("payment_service.services.WEBHOOK_TIMEOUT", 0.01)

    async def slow_dns(*_, **__):
        await asyncio.sleep(10)

    monkeypatch.setattr("payment_service.services.resolve_target", slow_dns)
    assert await WebhookSender(repo).deliver_one()
    repo.finish.assert_awaited_once_with(item, "TimeoutError")
