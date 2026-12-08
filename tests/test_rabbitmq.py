import asyncio
import os
from uuid import uuid4

import pytest

pytestmark = pytest.mark.integration


async def test_mandatory_publish_and_ttl_dead_letter():
    url = os.environ.get("TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("TEST_RABBITMQ_URL is not configured")
    from faststream.rabbit import RabbitQueue, QueueType
    from payment_service.broker import RabbitPublisher, make_broker
    from payment_service.config import Settings

    name = f"test.{uuid4().hex}"
    broker = make_broker(Settings(api_key="test-secret-key-123", rabbitmq_url=url))
    async with broker:
        target = await broker.declare_queue(RabbitQueue(name, queue_type=QueueType.QUORUM, durable=True))
        retry = await broker.declare_queue(RabbitQueue(name + ".retry", queue_type=QueueType.QUORUM, durable=True,
            arguments={"x-message-ttl": 1000, "x-dead-letter-exchange": "",
                       "x-dead-letter-routing-key": name, "x-dead-letter-strategy": "at-least-once",
                       "x-overflow": "reject-publish"}))
        publisher = RabbitPublisher(broker)
        try:
            with pytest.raises(Exception):
                await publisher.publish({"test": True}, name + ".missing")
            await publisher.publish({"test": True}, name + ".retry")
            message = None
            async with asyncio.timeout(10):
                while message is None:
                    message = await target.get(fail=False)
                    if message is None:
                        await asyncio.sleep(0.1)
            assert b'"test"' in message.body
            await message.ack()
        finally:
            await retry.delete(if_unused=False, if_empty=False)
            await target.delete(if_unused=False, if_empty=False)
