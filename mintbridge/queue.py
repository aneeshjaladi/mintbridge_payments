"""RabbitMQ topology + publisher (aio-pika).

    payments (direct exchange)
      |-- "settle"        --> payments.settle        main work queue; rejected msgs -> DLX
      |-- "settle.retry"  --> payments.settle.retry  no consumer; per-message TTL, on expiry
      |                                              dead-letters BACK into payments/"settle"
    payments.dlx (direct)
      |-- "settle"        --> payments.settle.dlq    parking lot after max attempts

So "retry with backoff" is just: publish to the retry queue with expiration=<delay>.
Known caveat (see README): RabbitMQ only expires from the head of a queue, so one long-delay
message can briefly hold up shorter ones behind it. Fix at scale: one retry queue per delay tier.
"""

import json
import uuid
from typing import Protocol

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractRobustConnection

EXCHANGE = "payments"
DLX = "payments.dlx"
QUEUE = "payments.settle"
RETRY_QUEUE = "payments.settle.retry"
DLQ = "payments.settle.dlq"


class SettlementPublisher(Protocol):
    async def publish_settlement(self, payment_id: uuid.UUID, attempt: int = 0) -> None: ...
    async def publish_retry(
        self, payment_id: uuid.UUID, attempt: int, delay_seconds: float
    ) -> None: ...
    async def publish_dead(self, payment_id: uuid.UUID, attempt: int, reason: str) -> None: ...
    async def close(self) -> None: ...


async def declare_topology(channel: AbstractChannel) -> aio_pika.abc.AbstractQueue:
    ex = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    dlx = await channel.declare_exchange(DLX, aio_pika.ExchangeType.DIRECT, durable=True)

    main = await channel.declare_queue(
        QUEUE,
        durable=True,
        arguments={"x-dead-letter-exchange": DLX, "x-dead-letter-routing-key": "settle"},
    )
    await main.bind(ex, routing_key="settle")

    retry = await channel.declare_queue(
        RETRY_QUEUE,
        durable=True,
        arguments={"x-dead-letter-exchange": EXCHANGE, "x-dead-letter-routing-key": "settle"},
    )
    await retry.bind(ex, routing_key="settle.retry")

    dlq = await channel.declare_queue(DLQ, durable=True)
    await dlq.bind(dlx, routing_key="settle")
    return main


class RabbitPublisher:
    def __init__(self, connection: AbstractRobustConnection, channel: AbstractChannel) -> None:
        self._conn = connection
        self._channel = channel

    @classmethod
    async def connect(cls, url: str) -> "RabbitPublisher":
        conn = await aio_pika.connect_robust(url)
        channel = await conn.channel(publisher_confirms=True)  # broker confirms every publish
        await declare_topology(channel)
        return cls(conn, channel)

    async def _publish(
        self,
        exchange: str,
        routing_key: str,
        payment_id: uuid.UUID,
        attempt: int,
        expiration: float | None = None,
        extra: dict[str, object] | None = None,
    ) -> None:
        body = {"payment_id": str(payment_id), **(extra or {})}
        msg = aio_pika.Message(
            json.dumps(body).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={"x-attempt": attempt},
            expiration=expiration,
        )
        ex = await self._channel.get_exchange(exchange)
        await ex.publish(msg, routing_key=routing_key)

    async def publish_settlement(self, payment_id: uuid.UUID, attempt: int = 0) -> None:
        await self._publish(EXCHANGE, "settle", payment_id, attempt)

    async def publish_retry(
        self, payment_id: uuid.UUID, attempt: int, delay_seconds: float
    ) -> None:
        await self._publish(EXCHANGE, "settle.retry", payment_id, attempt, expiration=delay_seconds)

    async def publish_dead(self, payment_id: uuid.UUID, attempt: int, reason: str) -> None:
        await self._publish(DLX, "settle", payment_id, attempt, extra={"reason": reason})

    async def close(self) -> None:
        await self._conn.close()
