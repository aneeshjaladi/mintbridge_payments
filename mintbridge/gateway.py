"""Mock bank gateway: randomly succeeds, declines (permanent), times out or errors (transient).
Deterministic bank reference per payment id mimics a real bank's idempotency on its side."""

import asyncio
import hashlib
import random
import uuid
from dataclasses import dataclass
from typing import Protocol


class GatewayDeclined(Exception):
    """Permanent failure - retrying will not help."""


class GatewayTimeout(Exception):
    """Ambiguous: the bank may or may not have processed it. Safe to retry because the bank
    reference is derived from the payment id (idempotent on the bank side)."""


class GatewayTransientError(Exception):
    """5xx / connection reset - retry."""


@dataclass(frozen=True)
class GatewayResult:
    bank_reference: str


class Gateway(Protocol):
    async def charge(
        self, payment_id: uuid.UUID, amount_minor: int, currency: str
    ) -> GatewayResult: ...


def bank_reference_for(payment_id: uuid.UUID) -> str:
    return "BNK-" + hashlib.sha1(payment_id.bytes, usedforsecurity=False).hexdigest()[:12].upper()


class MockBankGateway:
    def __init__(
        self,
        success_rate: float = 0.70,
        decline_rate: float = 0.10,
        timeout_rate: float = 0.10,
        latency_seconds: float = 0.02,
        rng: random.Random | None = None,
    ) -> None:
        self.success_rate = success_rate
        self.decline_rate = decline_rate
        self.timeout_rate = timeout_rate
        self.latency = latency_seconds
        self.rng = rng or random.Random()  # noqa: S311

    async def charge(
        self, payment_id: uuid.UUID, amount_minor: int, currency: str
    ) -> GatewayResult:
        await asyncio.sleep(self.rng.uniform(0, self.latency))
        r = self.rng.random()
        if r < self.success_rate:
            return GatewayResult(bank_reference_for(payment_id))
        r -= self.success_rate
        if r < self.decline_rate:
            raise GatewayDeclined("declined_by_bank")
        r -= self.decline_rate
        if r < self.timeout_rate:
            raise GatewayTimeout("bank did not respond in time")
        raise GatewayTransientError("bank returned 503")
