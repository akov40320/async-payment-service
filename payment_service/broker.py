import asyncio
from typing import Any

from faststream import AckPolicy
from faststream.rabbit import Channel, QueueType, RabbitBroker, RabbitQueue
from pamqp.commands import Basic

from payment_service.config import PAYMENT_CONCURRENCY, PUBLISH_TIMEOUT, Settings
from payment_service.queues import DLQ, PAYMENTS_QUEUE, RETRY_QUEUES
from payment_service.services import PaymentConsumer


MAIN_QUEUE = RabbitQueue(PAYMENTS_QUEUE, queue_type=QueueType.QUORUM, durable=True, arguments={
    "x-delivery-limit": -1,
})
DEAD_QUEUE = RabbitQueue(DLQ, queue_type=QueueType.QUORUM, durable=True)
RETRIES = tuple(RabbitQueue(name, queue_type=QueueType.QUORUM, durable=True, arguments={
    "x-message-ttl": delay,
    "x-dead-letter-exchange": "",
    "x-dead-letter-routing-key": PAYMENTS_QUEUE,
    "x-dead-letter-strategy": "at-least-once",
    "x-overflow": "reject-publish",
}) for name, delay in zip(RETRY_QUEUES, (1000, 2000), strict=True))


class RabbitPublisher:
    def __init__(self, broker: RabbitBroker):
        self.broker = broker

    async def publish(self, payload: dict[str, Any], queue: str, *, message_id: str | None = None) -> None:
        async with asyncio.timeout(PUBLISH_TIMEOUT):
            confirmation = await self.broker.publish(
                payload, queue=queue, mandatory=True, persist=True,
                timeout=PUBLISH_TIMEOUT, message_id=message_id,
            )
        if confirmation is not True and not isinstance(confirmation, Basic.Ack):
            raise RuntimeError(f"RabbitMQ did not confirm delivery to {queue}")


def make_broker(settings: Settings) -> RabbitBroker:
    return RabbitBroker(settings.rabbitmq_url, default_channel=Channel(
        prefetch_count=PAYMENT_CONCURRENCY,
        publisher_confirms=True, on_return_raises=True,
    ))


def register_consumer(broker: RabbitBroker, consumer: PaymentConsumer) -> None:
    async def raw_body(message):
        return message.body

    @broker.subscriber(MAIN_QUEUE, ack_policy=AckPolicy.NACK_ON_ERROR, no_reply=True, decoder=raw_body)
    async def handle_payment(payload: Any) -> None:
        await consumer.handle(payload)


async def declare_queues(broker: RabbitBroker) -> None:
    for queue in (MAIN_QUEUE, DEAD_QUEUE, *RETRIES):
        await broker.declare_queue(queue)
