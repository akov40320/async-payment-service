"""Exercise the complete Compose stack with a real HTTP webhook receiver."""
import asyncio
import json
import os
import socket
import threading
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.models import OutboxEvent, WebhookDelivery

pytestmark = pytest.mark.e2e


async def test_live_stack_and_webhook_retry():
    if os.environ.get("RUN_E2E") != "1":
        pytest.skip("Start the Compose stack and set RUN_E2E=1")
    if os.environ.get("ALLOW_PRIVATE_WEBHOOKS", "false").lower() != "true":
        pytest.fail("Set ALLOW_PRIVATE_WEBHOOKS=true for the isolated E2E stack")
    calls = defaultdict(list)
    lock = threading.Lock()

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            with lock:
                calls[self.path].append((self.headers["X-Webhook-Event-Id"], body))
                attempt = len(calls[self.path])
            status = 503 if self.path == "/dead" or (self.path == "/retry" and attempt < 3) else 204
            self.send_response(status)
            self.end_headers()

        def log_message(self, *_):
            pass

    class TestHTTPServer(ThreadingHTTPServer):
        request_queue_size = 32

    receiver = TestHTTPServer(("0.0.0.0", 0), Receiver)
    thread = threading.Thread(target=receiver.serve_forever, daemon=True)
    thread.start()
    host = socket.gethostbyname(socket.gethostname())
    callback = f"http://{host}:{receiver.server_port}"
    engine = create_async_engine(os.environ["TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine)
    headers = {"X-API-Key": os.environ["API_KEY"]}
    prefix = uuid4().hex
    try:
        async with httpx.AsyncClient(base_url=os.environ.get("TEST_API_URL", "http://api:8000"), timeout=10, headers=headers) as client:
            async def submit(path, key):
                response = await client.post("/api/v1/payments", headers={"Idempotency-Key": key},
                    json={"amount": "10.00", "currency": "RUB", "description": "E2E payment",
                          "metadata": {"test": prefix}, "webhook_url": callback + path})
                assert response.status_code == 202, response.text
                return UUID(response.json()["payment_id"])

            retry_id, dead_id = await asyncio.gather(submit("/retry", prefix + "retry"),
                                                     submit("/dead", prefix + "dead"))
            # Concurrent POSTs exercise the actual API, PostgreSQL and broker.
            ids = await asyncio.gather(*(submit(f"/ok/{i}", f"{prefix}-{i}") for i in range(24)))
            repeated = await asyncio.gather(*(submit("/retry", prefix + "retry") for _ in range(8)))
            assert all(p == retry_id for p in repeated)
            all_ids = [retry_id, dead_id, *ids]
            assert len(set(all_ids)) == 26
            async with asyncio.timeout(90):
                while True:
                    async with sessions() as session:
                        deliveries = (await session.scalars(select(WebhookDelivery).where(
                            WebhookDelivery.payment_id.in_(all_ids)))).all()
                        if len(deliveries) == len(all_ids) and all(
                            row.delivered_at or row.dead_at for row in deliveries):
                            break
                    await asyncio.sleep(0.5)
            by_payment = {row.payment_id: row for row in deliveries}
            assert by_payment[retry_id].attempts == 3 and by_payment[retry_id].delivered_at
            assert by_payment[dead_id].attempts == 3 and by_payment[dead_id].dead_at
            assert all(by_payment[p].delivered_at for p in ids)
            async with sessions() as session:
                events = (await session.scalars(select(OutboxEvent).where(
                    OutboxEvent.payment_id.in_(all_ids)))).all()
                assert len(events) == len(all_ids) and all(event.published_at for event in events)
            with lock:
                assert len(calls["/retry"]) == len(calls["/dead"]) == 3
                assert len({event for event, _ in calls["/retry"]}) == 1
                assert all(body["status"] in {"succeeded", "failed"} for _, body in calls["/retry"])
            for payment_id in all_ids:
                response = await client.get(f"/api/v1/payments/{payment_id}")
                assert response.status_code == 200 and response.json()["status"] in {"succeeded", "failed"}
    finally:
        await engine.dispose()
        receiver.shutdown()
        receiver.server_close()
        thread.join(timeout=3)


async def test_live_final_attempt_recovery_publishes_dlq():
    if os.environ.get("RUN_E2E") != "1":
        pytest.skip("Start the isolated Compose stack and set RUN_E2E=1")
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal

    from payment_service.broker import DEAD_QUEUE, make_broker
    from payment_service.config import Settings
    from payment_service.models import Payment
    from payment_service.queues import DLQ

    engine = create_async_engine(os.environ["TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    payment_id = uuid4()
    try:
        # Seed the durable state left by a process that crashed during its final attempt.
        async with sessions.begin() as session:
            session.add(Payment(id=payment_id, amount=Decimal("1.00"), currency="RUB",
                                description="Expired final attempt", metadata_json={}, status="pending",
                                idempotency_key=payment_id.hex, request_hash="0" * 64,
                                webhook_url="http://127.0.0.1:9/hook", processing_attempts=3,
                                processing_token=uuid4(),
                                processing_until=datetime.now(UTC) - timedelta(seconds=1)))
        async with asyncio.timeout(30):
            while True:
                async with sessions() as session:
                    payment = await session.get(Payment, payment_id)
                    event = await session.scalar(select(OutboxEvent).where(
                        OutboxEvent.payment_id == payment_id, OutboxEvent.queue == DLQ))
                    if payment.status == "failed" and event is not None and event.published_at:
                        break
                await asyncio.sleep(0.25)
        assert payment.processing_attempts == 3 and payment.processed_at
        assert payment.processing_token is None
        assert event.payload == {"payment_id": str(payment_id), "attempt": 3,
                                 "error": "processing_lease_expired"}
        async with sessions() as session:
            delivery = await session.scalar(select(WebhookDelivery).where(WebhookDelivery.payment_id == payment_id))
            assert delivery is not None and delivery.payload["status"] == "failed"
        broker = make_broker(Settings(api_key=os.environ["API_KEY"],
                                      rabbitmq_url=os.environ["TEST_RABBITMQ_URL"]))
        async with broker:
            queue = await broker.declare_queue(DEAD_QUEUE)
            # This stack is isolated; preserve unrelated DLQ messages rather than ACKing them.
            held = []
            try:
                async with asyncio.timeout(10):
                    while True:
                        message = await queue.get(fail=False)
                        if message is None:
                            await asyncio.sleep(0.1)
                            continue
                        payload = json.loads(message.body)
                        if payload.get("payment_id") == str(payment_id):
                            await message.ack()
                            break
                        held.append(message)
            finally:
                for message in held:
                    await message.nack(requeue=True)
    finally:
        await engine.dispose()
