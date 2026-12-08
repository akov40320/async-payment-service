import asyncio
import logging
import signal

from payment_service.broker import RabbitPublisher, declare_queues, make_broker, register_consumer
from payment_service.config import POLL_INTERVAL, WEBHOOK_CONCURRENCY, Settings
from payment_service.db import Database
from payment_service.repositories.outbox import OutboxRepository
from payment_service.repositories.payments import PaymentRepository
from payment_service.repositories.webhooks import WebhookRepository
from payment_service.services import OutboxPublisher, PaymentConsumer, PaymentProcessor, WebhookSender, poll


async def run() -> None:
    settings = Settings()
    db = Database(settings)
    broker = make_broker(settings)
    publisher = RabbitPublisher(broker)
    payments = PaymentRepository(db.sessions)
    outbox_repo = OutboxRepository(db.sessions)
    webhook_repo = WebhookRepository(db.sessions)
    processor = PaymentProcessor(payments)
    outbox = OutboxPublisher(outbox_repo, publisher)
    webhooks = WebhookSender(webhook_repo, allow_private=settings.allow_private_webhooks,
                             concurrency=WEBHOOK_CONCURRENCY)
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopped.set)
        except NotImplementedError:
            pass

    try:
        register_consumer(broker, PaymentConsumer(processor, webhooks, publisher))
        await broker.connect()
        try:
            await declare_queues(broker)
            await broker.start()
            tasks = [asyncio.create_task(poll(outbox.run_batch, POLL_INTERVAL)),
                     asyncio.create_task(poll(payments.recover_expired, POLL_INTERVAL)),
                     asyncio.create_task(poll(webhook_repo.recover_expired, POLL_INTERVAL))]
            tasks.extend(asyncio.create_task(poll(webhooks.deliver_one, POLL_INTERVAL))
                         for _ in range(WEBHOOK_CONCURRENCY))
            try:
                await stopped.wait()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            await broker.stop()
    finally:
        await db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(run())
