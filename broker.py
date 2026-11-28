import json
import os

import aio_pika


async def connect():
    return await aio_pika.connect_robust(os.environ["AMQP_URL"])


async def publish(channel, queue, payload, event_type):
    message = aio_pika.Message(
        json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        content_type="application/json",
        type=event_type,
        message_id=payload["id"],
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await channel.default_exchange.publish(
        message, routing_key=queue, mandatory=True, timeout=5,
    )
