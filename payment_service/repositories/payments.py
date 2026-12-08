from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.config import MAX_ATTEMPTS, PAYMENT_LEASE_SECONDS
from payment_service.models import OutboxEvent, Payment, Status, WebhookDelivery
from payment_service.queues import DLQ, PAYMENTS_QUEUE, RETRY_QUEUES
from payment_service.schemas import PaymentCreate


class IdempotencyConflict(Exception):
    pass


class PaymentNotFound(Exception):
    pass


@dataclass(frozen=True)
class Claim:
    state: Literal["claimed", "ignored"]
    token: UUID | None = None


class PaymentRepository:
    def __init__(self, sessions: async_sessionmaker):
        self.sessions = sessions

    @staticmethod
    async def _lock(session: AsyncSession, payment_id: UUID) -> Payment | None:
        return await session.scalar(select(Payment).where(
            Payment.id == payment_id
        ).with_for_update())

    @staticmethod
    def _enqueue(session: AsyncSession, payment: Payment, queue: str, attempt: int,
                 error: str | None = None) -> None:
        payload = {"payment_id": str(payment.id), "attempt": attempt}
        if error is not None:
            payload["error"] = error
        session.add(OutboxEvent(payment_id=payment.id, queue=queue, payload=payload))

    @staticmethod
    def _finish(session: AsyncSession, payment: Payment, status: Status, now: datetime) -> None:
        payment.status = status.value
        payment.processed_at = now
        payment.processing_token = None
        payment.processing_until = None
        session.add(WebhookDelivery(
            payment_id=payment.id, url=payment.webhook_url,
            payload={"payment_id": str(payment.id), "status": status.value,
                     "amount": str(payment.amount), "currency": payment.currency,
                     "processed_at": now.isoformat()},
        ))

    def _fail_attempt(self, session: AsyncSession, payment: Payment, now: datetime,
                      reason: str) -> bool:
        payment.processing_token = None
        payment.processing_until = None
        attempt = payment.processing_attempts
        if attempt >= MAX_ATTEMPTS:
            self._finish(session, payment, Status.FAILED, now)
            self._enqueue(session, payment, DLQ, attempt, reason)
            return True
        self._enqueue(session, payment, RETRY_QUEUES[attempt - 1], attempt + 1)
        return False

    async def create(self, data: PaymentCreate, key: str, fingerprint: str) -> Payment:
        async with self.sessions.begin() as session:
            # PostgreSQL arbitrates concurrent requests on the unique key.
            statement = insert(Payment).values(
                id=uuid4(), amount=data.amount, currency=data.currency.value,
                description=data.description, metadata_json=data.metadata,
                status=Status.PENDING.value, idempotency_key=key,
                request_hash=fingerprint, webhook_url=str(data.webhook_url),
            ).on_conflict_do_nothing(index_elements=[Payment.idempotency_key]).returning(Payment)
            payment = await session.scalar(statement)
            if payment is not None:
                self._enqueue(session, payment, PAYMENTS_QUEUE, 1)
                return payment
            # READ COMMITTED gives this statement a fresh snapshot after the conflict.
            existing = (await session.scalars(select(Payment).where(
                Payment.idempotency_key == key
            ))).one()
            if existing.request_hash != fingerprint:
                raise IdempotencyConflict
            return existing

    async def get(self, payment_id: UUID) -> Payment | None:
        async with self.sessions() as session:
            return await session.get(Payment, payment_id)

    async def claim(self, payment_id: UUID, attempt: int = 1) -> Claim:
        async with self.sessions.begin() as session:
            payment = await self._lock(session, payment_id)
            if payment is None:
                raise PaymentNotFound(str(payment_id))
            # An attempt can be claimed only once, regardless of broker redeliveries.
            # An expired in-flight attempt is recovered separately from durable DB state.
            if (payment.status != Status.PENDING or payment.processing_token is not None
                    or attempt != payment.processing_attempts + 1 or attempt > MAX_ATTEMPTS):
                return Claim("ignored")
            now = await session.scalar(select(func.clock_timestamp()))
            token = uuid4()
            payment.processing_token = token
            payment.processing_until = now + timedelta(seconds=PAYMENT_LEASE_SECONDS)
            payment.processing_attempts = attempt
            return Claim("claimed", token)

    async def complete(self, payment_id: UUID, token: UUID, status: Status) -> bool:
        if status not in (Status.SUCCEEDED, Status.FAILED):
            raise ValueError("Gateway must return a terminal status")
        async with self.sessions.begin() as session:
            payment = await self._lock(session, payment_id)
            if (payment is None or payment.status != Status.PENDING
                    or payment.processing_token != token):
                return False
            now = await session.scalar(select(func.clock_timestamp()))
            self._finish(session, payment, status, now)
            return True

    async def fail(self, payment_id: UUID, token: UUID, reason: str) -> bool:
        async with self.sessions.begin() as session:
            payment = await self._lock(session, payment_id)
            if (payment is None or payment.status != Status.PENDING
                    or payment.processing_token != token):
                return False
            now = await session.scalar(select(func.clock_timestamp()))
            return self._fail_attempt(session, payment, now, reason)

    async def recover_expired(self, limit: int = 32) -> int:
        """Recover crashes even if every duplicate message has already been ACKed."""
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            payments = (await session.scalars(select(Payment).where(
                Payment.status == Status.PENDING,
                Payment.processing_until <= now,
            ).order_by(Payment.processing_until, Payment.id).limit(limit)
                .with_for_update(skip_locked=True))).all()
            for payment in payments:
                self._fail_attempt(session, payment, now, "processing_lease_expired")
            return len(payments)
