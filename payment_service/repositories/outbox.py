from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from payment_service.config import DELIVERY_LEASE_SECONDS
from payment_service.models import OutboxEvent


@dataclass(frozen=True)
class OutboxItem:
    id: UUID
    token: UUID
    payload: dict[str, Any]
    attempts: int
    queue: str = "payments.new"


class OutboxRepository:
    def __init__(self, sessions: async_sessionmaker):
        self.sessions = sessions

    async def claim(self, limit: int) -> list[OutboxItem]:
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            rows = (await session.scalars(select(OutboxEvent).where(
                OutboxEvent.published_at.is_(None), OutboxEvent.available_at <= now,
                or_(OutboxEvent.lease_until.is_(None), OutboxEvent.lease_until <= now),
            ).order_by(OutboxEvent.available_at, OutboxEvent.id).limit(limit)
                .with_for_update(skip_locked=True))).all()
            items = []
            for row in rows:
                token = uuid4()
                row.lease_token = token
                row.lease_until = now + timedelta(seconds=DELIVERY_LEASE_SECONDS)
                row.attempts += 1
                items.append(OutboxItem(row.id, token, row.payload, row.attempts, row.queue))
            return items

    async def finish(self, item: OutboxItem, *, published: bool) -> None:
        async with self.sessions.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            values = {"lease_token": None, "lease_until": None}
            if published:
                values["published_at"] = now
            else:
                values["available_at"] = now + timedelta(seconds=min(2 ** min(item.attempts - 1, 8), 300))
            await session.execute(update(OutboxEvent).where(
                OutboxEvent.id == item.id, OutboxEvent.lease_token == item.token,
                OutboxEvent.published_at.is_(None),
            ).values(**values))
