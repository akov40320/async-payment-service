import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.models import Base, OutboxEvent, Payment, Status, WebhookDelivery
from payment_service.queues import DLQ, PAYMENTS_QUEUE, RETRY_QUEUES
from payment_service.repositories.outbox import OutboxRepository
from payment_service.repositories.payments import IdempotencyConflict, PaymentRepository
from payment_service.repositories.webhooks import WebhookRepository
from payment_service.schemas import PaymentCreate
from payment_service.services import PaymentProcessor, PaymentService

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def sessions():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not configured")
    schema = "test_" + uuid4().hex
    admin = create_async_engine(url)
    async with admin.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_async_engine(url, pool_size=4, max_overflow=0,
                                 connect_args={"server_settings": {"search_path": schema}})
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()
        async with admin.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()


def body(amount="10.00"):
    return PaymentCreate(amount=amount, currency="RUB", description="order",
                         webhook_url="https://example.com/hook")


async def test_concurrent_idempotency(sessions):
    service = PaymentService(PaymentRepository(sessions))
    result = await asyncio.gather(*(service.create(body(), "same-key") for _ in range(32)))
    assert len({p.id for p in result}) == 1
    with pytest.raises(IdempotencyConflict):
        await service.create(body("11.00"), "same-key")
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 1


async def test_parallel_gateway_uses_no_db_connections_and_fences_duplicates(sessions):
    repo = PaymentRepository(sessions)
    service = PaymentService(repo)
    payments = await asyncio.gather(*(service.create(body(), f"order-{i}") for i in range(12)))
    entered = 0
    all_entered = asyncio.Event()
    release = asyncio.Event()

    async def gateway():
        nonlocal entered
        entered += 1
        if entered == len(payments):
            all_entered.set()
        await release.wait()
        return Status.SUCCEEDED

    processor = PaymentProcessor(repo, gateway)
    tasks = [asyncio.create_task(processor.process(p.id)) for p in payments]
    # Duplicate delivery must not cause another gateway invocation.
    tasks.append(asyncio.create_task(processor.process(payments[0].id)))
    try:
        # 12 gateway calls must enter concurrently even though only 4 connections exist.
        await asyncio.wait_for(all_entered.wait(), 10)
        await asyncio.wait_for(service.get(payments[0].id), 2)
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 10)
    assert entered == len(payments)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(WebhookDelivery)) == len(payments)
        assert await session.scalar(select(func.count()).select_from(Payment).where(
            Payment.status == "succeeded")) == len(payments)


async def test_expired_payment_lease_and_stale_owner(sessions):
    repo = PaymentRepository(sessions)
    p = await PaymentService(repo).create(body(), "lease")
    first = await repo.claim(p.id)
    assert (await repo.claim(p.id)).state == "ignored"
    async with sessions.begin() as session:
        await session.execute(update(Payment).where(Payment.id == p.id).values(
            processing_until=datetime.now(UTC) - timedelta(seconds=1)))
    assert await repo.recover_expired() == 1
    second = await repo.claim(p.id, 2)
    assert first.token != second.token
    assert not await repo.complete(p.id, first.token, Status.FAILED)
    assert await repo.complete(p.id, second.token, Status.SUCCEEDED)


async def test_outbox_reclaim_and_fencing(sessions):
    payment = await PaymentService(PaymentRepository(sessions)).create(body(), "outbox")
    repo = OutboxRepository(sessions)
    first, = await repo.claim(10)
    assert first.payload["payment_id"] == str(payment.id)
    assert not await repo.claim(10)
    async with sessions.begin() as session:
        await session.execute(update(OutboxEvent).values(lease_until=datetime.now(UTC) - timedelta(seconds=1)))
    second, = await repo.claim(10)
    assert first.id == second.id and first.token != second.token
    await repo.finish(first, published=True)
    async with sessions() as session:
        assert (await session.get(OutboxEvent, first.id)).published_at is None
    await repo.finish(second, published=True)
    assert not await repo.claim(10)


async def test_webhook_stops_after_three_attempts(sessions):
    payments = PaymentRepository(sessions)
    p = await PaymentService(payments).create(body(), "webhook")
    claim = await payments.claim(p.id)
    assert await payments.complete(p.id, claim.token, Status.FAILED)
    repo = WebhookRepository(sessions)
    ids = set()
    for attempt in range(1, 4):
        item = await repo.claim(p.id)
        ids.add(item.id)
        assert item.attempts == attempt
        await repo.finish(item, "HTTP 503")
        if attempt < 3:
            async with sessions.begin() as session:
                await session.execute(update(WebhookDelivery).values(
                    available_at=datetime.now(UTC) - timedelta(seconds=1)))
    assert len(ids) == 1
    assert await repo.claim(p.id) is None
    async with sessions() as session:
        row = await session.scalar(select(WebhookDelivery))
        assert row.attempts == 3 and row.dead_at is not None and row.delivered_at is None
        assert (await session.get(Payment, p.id)).status == "failed"


async def test_interrupted_last_webhook_attempt_becomes_dead(sessions):
    payments = PaymentRepository(sessions)
    p = await PaymentService(payments).create(body(), "crash")
    claim = await payments.claim(p.id)
    await payments.complete(p.id, claim.token, Status.SUCCEEDED)
    repo = WebhookRepository(sessions)
    async with sessions.begin() as session:
        await session.execute(update(WebhookDelivery).values(attempts=2))
    third = await repo.claim(p.id)
    assert third.attempts == 3
    async with sessions.begin() as session:
        await session.execute(update(WebhookDelivery).values(
            lease_until=datetime.now(UTC) - timedelta(seconds=1)))
    assert await repo.recover_expired() == 1
    assert await repo.claim(p.id) is None
    await repo.finish(third, None)  # A stale completion cannot resurrect a dead delivery.
    async with sessions() as session:
        row = await session.scalar(select(WebhookDelivery))
        assert row.dead_at is not None and row.delivered_at is None


async def test_failed_outbox_publish_keeps_event(sessions):
    from unittest.mock import AsyncMock
    from payment_service.services import OutboxPublisher

    await PaymentService(PaymentRepository(sessions)).create(body(), "publish-failure")
    repo = OutboxRepository(sessions)
    publisher = AsyncMock()
    publisher.publish.side_effect = RuntimeError("unroutable")
    assert await OutboxPublisher(repo, publisher).run_batch() == 1
    async with sessions() as session:
        row = await session.scalar(select(OutboxEvent))
        assert row.published_at is None and row.lease_until is None and row.attempts == 1
    async with sessions.begin() as session:
        await session.execute(update(OutboxEvent).values(
            available_at=datetime.now(UTC) - timedelta(seconds=1)))
    publisher.publish.side_effect = None
    await OutboxPublisher(repo, publisher).run_batch()
    async with sessions() as session:
        assert (await session.scalar(select(OutboxEvent))).published_at is not None


async def test_three_gateway_failures_are_terminal_even_with_duplicate_messages(sessions):
    from unittest.mock import AsyncMock

    repo = PaymentRepository(sessions)
    p = await PaymentService(repo).create(body(), "three-attempts")
    gateway = AsyncMock(side_effect=RuntimeError("test gateway failure"))
    processor = PaymentProcessor(repo, gateway)
    for attempt in range(1, 4):
        results = await asyncio.gather(*(processor.process(p.id, attempt) for _ in range(12)))
        assert sum(results) == int(attempt == 3)
    assert gateway.await_count == 3
    async with sessions() as session:
        current = await session.get(Payment, p.id)
        assert current.status == "failed" and current.processed_at
        assert current.processing_attempts == 3 and current.processing_token is None
        events = (await session.scalars(select(OutboxEvent).where(OutboxEvent.payment_id == p.id))).all()
        assert {e.queue: e.payload["attempt"] for e in events} == {
            PAYMENTS_QUEUE: 1, RETRY_QUEUES[0]: 2, RETRY_QUEUES[1]: 3, DLQ: 3,
        }
        assert await session.scalar(select(func.count()).select_from(WebhookDelivery)) == 1


async def test_worker_crashes_on_all_three_attempts(sessions):
    repo = PaymentRepository(sessions)
    p = await PaymentService(repo).create(body(), "crash-all")
    for attempt in range(1, 4):
        claim = await repo.claim(p.id, attempt)
        assert claim.state == "claimed"
        async with sessions.begin() as session:
            await session.execute(update(Payment).where(Payment.id == p.id).values(
                processing_until=datetime.now(UTC) - timedelta(seconds=1)))
        results = await asyncio.gather(*(repo.recover_expired() for _ in range(4)))
        assert sum(results) == 1
        assert not await repo.complete(p.id, claim.token, Status.SUCCEEDED)
    async with sessions() as session:
        row = await session.get(Payment, p.id)
        assert row.status == "failed" and row.processing_attempts == 3
        assert await session.scalar(select(func.count()).select_from(WebhookDelivery)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.queue == DLQ)) == 1


async def test_alembic_upgrade_matches_models_and_downgrade():
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import inspect

    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not configured")
    schema = "test_" + uuid4().hex
    admin = create_async_engine(url)
    async with admin.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}})
    try:
        async with engine.begin() as conn:
            def check_migrations(connection):
                config = Config("alembic.ini")
                config.attributes["connection"] = connection
                command.upgrade(config, "head")
                command.check(config)
                assert {"payments", "outbox", "webhook_deliveries"} <= set(inspect(connection).get_table_names())
                command.downgrade(config, "base")
                assert not {"payments", "outbox", "webhook_deliveries"} & set(inspect(connection).get_table_names())
            await conn.run_sync(check_migrations)
    finally:
        await engine.dispose()
        async with admin.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()
