import asyncio
import json
import random
import uuid

import aio_pika
import pytest
from sqlalchemy import select

from mintbridge.config import Settings
from mintbridge.gateway import (
    GatewayDeclined,
    GatewayResult,
    GatewayTimeout,
    GatewayTransientError,
    MockBankGateway,
    bank_reference_for,
)
from mintbridge.models import Payment
from mintbridge.queue import DLQ, QUEUE, RETRY_QUEUE, RabbitPublisher, declare_topology
from mintbridge.worker.__main__ import consume_settlements
from mintbridge.worker.settlement import backoff_delay, handle_message
from tests.conftest import Env, make_world, post_payment


class ScriptedGateway:
    """Returns/raises the scripted outcomes in order; repeats the last one forever."""

    def __init__(self, *outcomes: object) -> None:
        self.outcomes = list(outcomes)
        self.calls = 0

    async def charge(
        self, payment_id: uuid.UUID, amount_minor: int, currency: str
    ) -> GatewayResult:
        o = self.outcomes[min(self.calls, len(self.outcomes) - 1)]
        self.calls += 1
        if isinstance(o, Exception):
            raise o
        return GatewayResult(bank_reference_for(payment_id))


def _msg(pid: uuid.UUID) -> bytes:
    return json.dumps({"payment_id": str(pid)}).encode()


# ----------------------------------------------------------------------------- pure pieces


def test_backoff_is_exponential_capped_and_jittered() -> None:
    rng = random.Random(1)
    for attempt in range(8):
        ceiling = min(30.0, 1.0 * 2**attempt)
        samples = [backoff_delay(attempt, 1.0, 30.0, rng) for _ in range(200)]
        assert all(ceiling / 2 <= s <= ceiling for s in samples)
        assert len(set(samples)) > 1  # jitter
    assert backoff_delay(20, 1.0, 30.0) <= 30.0


async def test_mock_gateway_produces_all_outcome_kinds() -> None:
    gw = MockBankGateway(0.25, 0.25, 0.25, latency_seconds=0, rng=random.Random(3))
    seen = set()
    for _ in range(200):
        try:
            await gw.charge(uuid.uuid4(), 100, "USD")
            seen.add("ok")
        except GatewayDeclined:
            seen.add("declined")
        except GatewayTimeout:
            seen.add("timeout")
        except GatewayTransientError:
            seen.add("error")
    assert seen == {"ok", "declined", "timeout", "error"}


# ----------------------------------------------------------------------------- decisions


async def test_retry_then_success(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway(GatewayTimeout("t"), GatewayTransientError("e"), "ok")

    d1 = await handle_message(_msg(pid), 0, env.sf, gw, env.settings)
    d2 = await handle_message(_msg(pid), 1, env.sf, gw, env.settings)
    d3 = await handle_message(_msg(pid), 2, env.sf, gw, env.settings)
    assert (d1.action, d2.action, d3.action) == ("retry", "retry", "ack")
    assert d1.delay_seconds > 0
    async with env.sf() as s:
        assert (
            await s.execute(select(Payment.status).where(Payment.id == pid))
        ).scalar_one() == "SETTLED"


async def test_gives_up_after_max_attempts_and_dead_letters(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway(GatewayTimeout("t"))
    n = env.settings.max_settlement_attempts
    actions = [
        (await handle_message(_msg(pid), a, env.sf, gw, env.settings)).action for a in range(n)
    ]
    assert actions == ["retry"] * (n - 1) + ["dead_letter"]
    async with env.sf() as s:
        p = (await s.execute(select(Payment).where(Payment.id == pid))).scalar_one()
    assert p.status == "FAILED" and p.failure_reason.startswith("max_attempts_exceeded")


async def test_poison_message_is_dead_lettered(env: Env) -> None:
    gw = ScriptedGateway("ok")
    for body in (b"not json", b'{"nope": 1}', b'{"payment_id": "zzz"}'):
        assert (await handle_message(body, 0, env.sf, gw, env.settings)).action == "dead_letter"
    assert gw.calls == 0


async def test_duplicate_message_after_settlement_is_acked_without_bank_call(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway("ok")
    await handle_message(_msg(pid), 0, env.sf, gw, env.settings)
    d = await handle_message(_msg(pid), 0, env.sf, gw, env.settings)
    assert d.action == "ack" and gw.calls == 1


# ----------------------------------------------------------------------------- real RabbitMQ


async def _purge(url: str) -> None:
    conn = await aio_pika.connect_robust(url)
    ch = await conn.channel()
    await declare_topology(ch)
    for q in (QUEUE, RETRY_QUEUE, DLQ):
        await (await ch.get_queue(q)).purge()
    await conn.close()


async def _wait_status(env: Env, pid: uuid.UUID, want: str, timeout: float = 15) -> str:  # noqa: ASYNC109
    status = ""
    for _ in range(int(timeout / 0.1)):
        async with env.sf() as s:
            status = (await s.execute(select(Payment.status).where(Payment.id == pid))).scalar_one()
        if status == want:
            break
        await asyncio.sleep(0.1)
    return status


async def _run_consumer(rabbit_url: str, env: Env, gw: ScriptedGateway, settings: Settings):  # type: ignore[no-untyped-def]
    publisher = await RabbitPublisher.connect(rabbit_url)
    stop = asyncio.Event()
    task = asyncio.create_task(
        consume_settlements(rabbit_url, env.sf, gw, publisher, settings, stop)
    )  # type: ignore[arg-type]
    await asyncio.sleep(0.5)
    return publisher, stop, task


@pytest.mark.integration
async def test_end_to_end_retry_through_rabbitmq(env: Env, rabbit_url: str) -> None:
    await _purge(rabbit_url)
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway(GatewayTimeout("t"), GatewayTransientError("e"), "ok")
    publisher, stop, task = await _run_consumer(rabbit_url, env, gw, env.settings)
    try:
        await publisher.publish_settlement(pid)
        assert await _wait_status(env, pid, "SETTLED") == "SETTLED"
        assert gw.calls == 3  # two failures, each delayed via the retry queue, then success
    finally:
        stop.set()
        await task
        await publisher.close()


@pytest.mark.integration
async def test_end_to_end_dead_letter_queue(env: Env, rabbit_url: str) -> None:
    await _purge(rabbit_url)
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway(GatewayTimeout("t"))
    publisher, stop, task = await _run_consumer(rabbit_url, env, gw, env.settings)
    try:
        await publisher.publish_settlement(pid)
        assert await _wait_status(env, pid, "FAILED") == "FAILED"
        conn = await aio_pika.connect_robust(rabbit_url)
        ch = await conn.channel()
        dlq = await declare_topology(ch) and await ch.get_queue(DLQ)
        msg = await dlq.get(timeout=5, fail=True)
        assert json.loads(msg.body)["payment_id"] == str(pid)
        assert json.loads(msg.body)["reason"] == "max_attempts_exceeded"
        await msg.ack()
        await conn.close()
        assert gw.calls == env.settings.max_settlement_attempts
    finally:
        stop.set()
        await task
        await publisher.close()


@pytest.mark.integration
async def test_duplicate_broker_delivery_settles_once(env: Env, rabbit_url: str) -> None:
    await _purge(rabbit_url)
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    gw = ScriptedGateway("ok")
    publisher, stop, task = await _run_consumer(rabbit_url, env, gw, env.settings)
    try:
        for _ in range(5):  # the same message delivered five times
            await publisher.publish_settlement(pid)
        assert await _wait_status(env, pid, "SETTLED") == "SETTLED"
        await asyncio.sleep(0.5)
        admin_balance = await env.http.get(f"/accounts/{w.src}", headers=w.tenant.headers)
        assert admin_balance.json()["balance_minor"] == 1_000_000 - 10_000  # charged once
    finally:
        stop.set()
        await task
        await publisher.close()
