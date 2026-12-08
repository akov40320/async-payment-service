import asyncio
import hashlib
import json
import logging
import random
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

import httpx
from pydantic import ValidationError

from payment_service.config import GATEWAY_TIMEOUT, MAX_ATTEMPTS, OUTBOX_BATCH_SIZE, WEBHOOK_TIMEOUT
from payment_service.models import Status
from payment_service.queues import DLQ, PAYMENTS_QUEUE, RETRY_QUEUES
from payment_service.repositories.outbox import OutboxItem, OutboxRepository
from payment_service.repositories.payments import PaymentNotFound, PaymentRepository
from payment_service.repositories.webhooks import WebhookRepository
from payment_service.schemas import PaymentCreate, PaymentEvent
from payment_service.webhook_urls import resolve_target

logger = logging.getLogger(__name__)


class Publisher(Protocol):
    async def publish(self, payload: dict[str, Any], queue: str, *, message_id: str | None = None) -> None: ...


def fingerprint(data: PaymentCreate) -> str:
    body = data.model_dump(mode="json")
    body["amount"] = format(data.amount.quantize(Decimal("0.01")), "f")
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                         allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


class PaymentService:
    def __init__(self, repository: PaymentRepository):
        self.repository = repository

    async def create(self, data: PaymentCreate, key: str):
        return await self.repository.create(data, key, fingerprint(data))

    async def get(self, payment_id: UUID):
        payment = await self.repository.get(payment_id)
        if payment is None:
            raise PaymentNotFound(str(payment_id))
        return payment


async def emulate_gateway() -> Status:
    await asyncio.sleep(random.uniform(2, 5))
    return Status.SUCCEEDED if random.random() < 0.9 else Status.FAILED


class PaymentProcessor:
    def __init__(self, repository: PaymentRepository,
                 gateway: Callable[[], Awaitable[Status]] = emulate_gateway):
        self.repository = repository
        self.gateway = gateway

    async def process(self, payment_id: UUID, attempt: int = 1) -> bool:
        claim = await self.repository.claim(payment_id, attempt)
        if claim.state == "ignored":
            return False
        assert claim.token is not None
        try:
            # The lease transaction has committed; no DB connection is held here.
            async with asyncio.timeout(GATEWAY_TIMEOUT):
                outcome = Status(await self.gateway())
            if outcome not in (Status.SUCCEEDED, Status.FAILED):
                raise ValueError("Invalid gateway result")
        except Exception as exc:
            logger.warning("Payment %s attempt %s failed: %s", payment_id, attempt, type(exc).__name__)
            # Retry/DLQ events are written atomically with the attempt transition.
            return await self.repository.fail(payment_id, claim.token, "gateway_error")
        # A DB error is not a gateway error. NACK; the lease is recoverable even
        # if the commit succeeded but the connection failed before returning.
        return await self.repository.complete(payment_id, claim.token, outcome)


class OutboxPublisher:
    def __init__(self, repository: OutboxRepository, publisher: Publisher):
        self.repository = repository
        self.publisher = publisher

    async def _publish_one(self, item: OutboxItem) -> None:
        try:
            await self.publisher.publish(item.payload, item.queue, message_id=str(item.id))
        except Exception:
            logger.warning("Outbox publication failed: %s", item.id, exc_info=True)
            await self.repository.finish(item, published=False)
        else:
            await self.repository.finish(item, published=True)

    async def run_batch(self) -> int:
        items = await self.repository.claim(OUTBOX_BATCH_SIZE)
        results = await asyncio.gather(*(self._publish_one(item) for item in items),
                                       return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                logger.error("Outbox result not persisted", exc_info=(type(result), result, result.__traceback__))
        return len(items)


class WebhookSender:
    def __init__(self, repository: WebhookRepository,
                 client_factory: Callable[[], httpx.AsyncClient] | None = None,
                 *, allow_private: bool = False, concurrency: int = 8):
        self.repository = repository
        self.client_factory = client_factory or (lambda: httpx.AsyncClient(
            timeout=WEBHOOK_TIMEOUT, follow_redirects=False, trust_env=False,
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=0),
        ))
        self.allow_private = allow_private
        self.slots = asyncio.Semaphore(concurrency)

    async def deliver_one(self, payment_id: UUID | None = None) -> bool:
        # Do not let slow callbacks occupy all payment-consumer slots.
        # The background pollers pick up a committed delivery if HTTP slots are busy.
        if payment_id is not None and self.slots.locked():
            return False
        async with self.slots:
            item = await self.repository.claim(payment_id)
            if item is None:
                return False
            error = None
            try:
                async with asyncio.timeout(WEBHOOK_TIMEOUT):
                    target, host, sni = await resolve_target(item.url, allow_private=self.allow_private)
                    # A fresh connection prevents cross-host TLS reuse and cookies
                    # leaking between callbacks that resolve to the same IP.
                    async with self.client_factory() as client:
                        async with client.stream(
                            "POST", target, json=item.payload,
                            headers={"X-Webhook-Event-Id": str(item.id), "Host": host},
                            extensions={"sni_hostname": sni}, follow_redirects=False,
                        ) as response:
                            response.raise_for_status()
            except (httpx.HTTPError, httpx.InvalidURL, TimeoutError, ValueError, OSError) as exc:
                error = (f"HTTP {exc.response.status_code}" if isinstance(exc, httpx.HTTPStatusError)
                         else type(exc).__name__)
                logger.warning("Webhook %s attempt %s/%s failed: %s",
                               item.id, item.attempts, MAX_ATTEMPTS, error)
            await self.repository.finish(item, error)
            return True


class PaymentConsumer:
    def __init__(self, processor: PaymentProcessor, webhooks: WebhookSender, publisher: Publisher):
        self.processor = processor
        self.webhooks = webhooks
        self.publisher = publisher

    async def handle(self, payload: Any) -> None:
        try:
            event = (PaymentEvent.model_validate_json(payload) if isinstance(payload, (bytes, str))
                     else PaymentEvent.model_validate(payload))
        except ValidationError:
            await self.publisher.publish({"error": "invalid_event"}, DLQ)
            return
        try:
            completed = await self.processor.process(event.payment_id, event.attempt)
        except PaymentNotFound:
            await self.publisher.publish({**event.model_dump(mode="json"), "error": "unknown_payment"}, DLQ)
            return
        except Exception:
            # No durable attempt transition was confirmed. Retain the delivery on DB failure.
            await asyncio.sleep(1)
            raise
        if completed:
            try:
                await self.webhooks.deliver_one(event.payment_id)
            except Exception:
                # The committed delivery row is recovered by the webhook loop.
                logger.exception("Immediate webhook attempt failed: %s", event.payment_id)


async def poll(work: Callable[[], Awaitable[int | bool]], interval: float) -> None:
    while True:
        try:
            if not await work():
                await asyncio.sleep(interval)
        except Exception:
            logger.exception("Background task failed")
            await asyncio.sleep(max(1, interval))
