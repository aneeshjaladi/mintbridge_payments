"""Worker process: settlement consumer + webhook dispatcher + republish sweeper.
Run with:  python -m mintbridge.worker
"""

import asyncio
import json
import logging
import signal
import uuid
from datetime import UTC, datetime, timedelta

import aio_pika
import httpx
from aio_pika.abc import AbstractIncomingMessage
from prometheus_client import start_http_server
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.config import Settings, get_settings
from mintbridge.core import (
    SETTLEMENT_DLQ,
    SETTLEMENT_RETRIES,
    configure_logging,
    log,
    make_engine,
    make_session_factory,
)
from mintbridge.gateway import Gateway, MockBankGateway
from mintbridge.models import Payment
from mintbridge.queue import RabbitPublisher, SettlementPublisher, declare_topology
from mintbridge.worker.settlement import handle_message
from mintbridge.worker.webhooks import deliver_due

logger = logging.getLogger("mintbridge.worker")


async def consume_settlements(
    url: str,
    sf: async_sessionmaker[AsyncSession],
    gateway: Gateway,
    publisher: SettlementPublisher,
    settings: Settings,
    stop: asyncio.Event,
) -> None:
    conn = await aio_pika.connect_robust(url)
    channel = await conn.channel()
    await channel.set_qos(prefetch_count=10)
    queue = await declare_topology(channel)

    async def on_message(msg: AbstractIncomingMessage) -> None:
        attempt = int(str(msg.headers.get("x-attempt", 0) or 0))
        decision = await handle_message(msg.body, attempt, sf, gateway, settings)
        # Publish the follow-up BEFORE acking. A crash in between => duplicate delivery,
        # which the idempotent handler absorbs. Reverse order could lose the retry.
        if decision.action == "retry":
            pid = _payment_id(msg.body)
            await publisher.publish_retry(pid, attempt + 1, decision.delay_seconds)
            SETTLEMENT_RETRIES.inc()
            await msg.ack()
        elif decision.action == "dead_letter":
            try:
                await publisher.publish_dead(_payment_id(msg.body), attempt + 1, decision.reason)
                SETTLEMENT_DLQ.inc()
                await msg.ack()
            except (ValueError, KeyError, TypeError):
                await msg.reject(requeue=False)  # poison message -> broker DLX
                SETTLEMENT_DLQ.inc()
        else:
            await msg.ack()

    await queue.consume(on_message)
    log(logger, "settlement consumer started")
    await stop.wait()
    await conn.close()


def _payment_id(body: bytes) -> uuid.UUID:
    return uuid.UUID(json.loads(body)["payment_id"])


async def webhook_loop(
    sf: async_sessionmaker[AsyncSession], settings: Settings, stop: asyncio.Event
) -> None:
    async with httpx.AsyncClient() as http:
        while not stop.is_set():
            try:
                n = await deliver_due(sf, http, settings)
            except Exception:
                logger.exception("webhook dispatcher error")
                n = 0
            if n == 0:
                await asyncio.sleep(1.0)


async def sweeper_loop(
    sf: async_sessionmaker[AsyncSession],
    publisher: SettlementPublisher,
    settings: Settings,
    stop: asyncio.Event,
) -> None:
    """Safety net for the 'committed to DB but publish failed' gap (a classic dual-write
    problem). Payments stuck in CREATED are re-published; the idempotent worker makes that safe."""
    while not stop.is_set():
        await asyncio.sleep(settings.republish_after_seconds)
        try:
            cutoff = datetime.now(UTC) - timedelta(seconds=settings.republish_after_seconds)
            async with sf() as s:
                ids = (
                    (
                        await s.execute(
                            select(Payment.id)
                            .where(Payment.status == "CREATED", Payment.created_at < cutoff)
                            .limit(500)
                        )
                    )
                    .scalars()
                    .all()
                )
            for pid in ids:
                await publisher.publish_settlement(pid)
            if ids:
                log(logger, "republished stuck payments", count=len(ids))
        except Exception:
            logger.exception("sweeper error")


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = make_engine(settings)
    sf = make_session_factory(engine)
    gateway = MockBankGateway(
        settings.gateway_success_rate, settings.gateway_decline_rate, settings.gateway_timeout_rate
    )
    publisher = await RabbitPublisher.connect(settings.rabbitmq_url)
    start_http_server(settings.worker_metrics_port)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            signal.signal(sig, lambda *_: stop.set())

    await asyncio.gather(
        consume_settlements(settings.rabbitmq_url, sf, gateway, publisher, settings, stop),
        webhook_loop(sf, settings, stop),
        sweeper_loop(sf, publisher, settings, stop),
    )
    await publisher.close()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
