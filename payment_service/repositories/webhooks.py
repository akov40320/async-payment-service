from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from payment_service.config import DELIVERY_LEASE_SECONDS, MAX_ATTEMPTS, retry_delay
from payment_service.models import WebhookDelivery


@dataclass(frozen=True)
class WebhookItem:
    id: UUID
    token: UUID
    url: str
    payload: dict[str, Any]
    attempts: int


class WebhookRepository:
    def __init__(self, sessions: async_sessionmaker):
        self.sessions = sessions

    async def claim(self, payment_id: UUID | None = None) -> WebhookItem | None:
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            scope = () if payment_id is None else (WebhookDelivery.payment_id == payment_id,)
            row = await session.scalar(select(WebhookDelivery).where(
                WebhookDelivery.delivered_at.is_(None), WebhookDelivery.dead_at.is_(None),
                *scope, WebhookDelivery.available_at <= now,
                or_(WebhookDelivery.lease_until.is_(None), WebhookDelivery.lease_until <= now),
                WebhookDelivery.attempts < MAX_ATTEMPTS,
            ).order_by(WebhookDelivery.available_at, WebhookDelivery.id).limit(1)
                .with_for_update(skip_locked=True))
            if row is None:
                return None
            token = uuid4()
            row.lease_token = token
            row.lease_until = now + timedelta(seconds=DELIVERY_LEASE_SECONDS)
            row.attempts += 1
            return WebhookItem(row.id, token, row.url, row.payload, row.attempts)

    async def recover_expired(self, limit: int = 32) -> int:
        # An interrupted final attempt must not leave the delivery stuck forever.
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            rows = (await session.scalars(select(WebhookDelivery).where(
                WebhookDelivery.delivered_at.is_(None), WebhookDelivery.dead_at.is_(None),
                WebhookDelivery.attempts == MAX_ATTEMPTS, WebhookDelivery.lease_until <= now,
            ).order_by(WebhookDelivery.lease_until, WebhookDelivery.id).limit(limit)
                .with_for_update(skip_locked=True))).all()
            for row in rows:
                row.dead_at = now
                row.lease_token = None
                row.lease_until = None
                row.last_error = "Delivery lease expired on final attempt"
            return len(rows)

    async def finish(self, item: WebhookItem, error: str | None) -> None:
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            values = {"lease_token": None, "lease_until": None, "last_error": error}
            if error is None:
                values["delivered_at"] = now
            elif item.attempts >= MAX_ATTEMPTS:
                values["dead_at"] = now
            else:
                values["available_at"] = now + timedelta(seconds=retry_delay(item.attempts))
            await session.execute(update(WebhookDelivery).where(
                WebhookDelivery.id == item.id, WebhookDelivery.lease_token == item.token,
                WebhookDelivery.delivered_at.is_(None), WebhookDelivery.dead_at.is_(None),
            ).values(**values))
