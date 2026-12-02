"""Settlement consumer.

Delivery is at-least-once, so every step is idempotent:
  * duplicate message for a finished payment   -> status check under row lock, ack, no-op
  * two workers racing on the same payment     -> second one blocks on FOR UPDATE, then sees SETTLED
  * crash after bank call but before DB commit -> retry; bank ref is derived from payment id
  * ledger double-post                         -> impossible: UNIQUE(payment_id, kind, leg)
The bank call happens OUTSIDE any DB transaction so we never hold row locks across the network.
"""

import json
import logging
import random
import uuid
from dataclasses import dataclass
from typing import Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.config import Settings
from mintbridge.core import GATEWAY_CALLS, log
from mintbridge.gateway import Gateway, GatewayDeclined, GatewayTimeout, GatewayTransientError
from mintbridge.models import Payment
from mintbridge.services.ledger import InsufficientFunds, post_settlement
from mintbridge.services.state_machine import transition

logger = logging.getLogger("mintbridge.worker.settlement")

Action = Literal["ack", "retry", "dead_letter"]


@dataclass(frozen=True)
class Decision:
    action: Action
    delay_seconds: float = 0.0
    reason: str = ""


def backoff_delay(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with 'equal jitter': half deterministic, half random.
    Jitter de-synchronises retries so a bank outage doesn't end in a thundering herd."""
    rng = rng or random.Random()  # noqa: S311
    ceiling = min(cap, base * (2**attempt))
    return ceiling / 2 + rng.uniform(0, ceiling / 2)


async def _locked_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    return (
        await session.execute(
            select(Payment)
            .where(Payment.id == payment_id)
            .with_for_update(key_share=True)  # FOR NO KEY UPDATE: does not block FK checks
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()


async def _fail(sf: async_sessionmaker[AsyncSession], payment_id: uuid.UUID, reason: str) -> None:
    async with sf() as s, s.begin():
        p = await _locked_payment(s, payment_id)
        if p is not None and p.status in ("CREATED", "PENDING"):
            if p.status == "CREATED":
                await transition(s, p.id, "PENDING", "worker")
            await transition(s, p.id, "FAILED", "worker", reason)


async def _settle(
    sf: async_sessionmaker[AsyncSession], payment_id: uuid.UUID, bank_reference: str
) -> None:
    async with sf() as s, s.begin():
        p = await _locked_payment(s, payment_id)
        if p is None or p.status != "PENDING":
            return  # a duplicate delivery already finished this payment
        try:
            async with s.begin_nested():  # savepoint: a failed posting writes nothing
                await post_settlement(s, p)
        except InsufficientFunds:
            await transition(s, p.id, "FAILED", "worker", "insufficient_funds")
            return
        p.bank_reference = bank_reference
        await transition(s, p.id, "SETTLED", "worker")


async def process_settlement(
    sf: async_sessionmaker[AsyncSession], gateway: Gateway, payment_id: uuid.UUID
) -> Literal["done", "retry"]:
    async with sf() as s, s.begin():
        p = await _locked_payment(s, payment_id)
        if p is None or p.status not in ("CREATED", "PENDING"):
            return "done"  # unknown or already terminal: duplicate delivery
        if p.status == "CREATED":
            await transition(s, p.id, "PENDING", "worker")
        amount, currency = p.source_amount_minor, p.source_currency

    try:
        result = await gateway.charge(payment_id, amount, currency)
    except GatewayDeclined as e:
        GATEWAY_CALLS.labels("declined").inc()
        await _fail(sf, payment_id, str(e))
        return "done"
    except GatewayTimeout:
        GATEWAY_CALLS.labels("timeout").inc()
        return "retry"
    except GatewayTransientError:
        GATEWAY_CALLS.labels("error").inc()
        return "retry"

    GATEWAY_CALLS.labels("success").inc()
    await _settle(sf, payment_id, result.bank_reference)
    return "done"


async def handle_message(
    body: bytes,
    attempt: int,
    sf: async_sessionmaker[AsyncSession],
    gateway: Gateway,
    settings: Settings,
    rng: random.Random | None = None,
) -> Decision:
    """Pure decision function: what should the consumer do with this delivery?
    `attempt` = number of failed attempts so far (0 on first delivery)."""
    try:
        payment_id = uuid.UUID(json.loads(body)["payment_id"])
    except (ValueError, KeyError, TypeError):
        return Decision("dead_letter", reason="malformed_message")  # poison message

    try:
        outcome = await process_settlement(sf, gateway, payment_id)
    except Exception:  # unexpected (DB down, bug...): treat like a transient failure
        logger.exception("settlement crashed", extra={"ctx": {"payment_id": str(payment_id)}})
        outcome = "retry"

    if outcome == "done":
        return Decision("ack")

    next_attempt = attempt + 1
    if next_attempt >= settings.max_settlement_attempts:
        await _fail(sf, payment_id, f"max_attempts_exceeded({next_attempt})")
        log(logger, "settlement dead-lettered", logging.WARNING, payment_id=str(payment_id))
        return Decision("dead_letter", reason="max_attempts_exceeded")
    delay = backoff_delay(
        attempt, settings.retry_base_delay_seconds, settings.retry_max_delay_seconds, rng
    )
    return Decision("retry", delay_seconds=delay)
