import asyncio
import itertools
import random
import uuid

import pytest
from sqlalchemy import func, select

from mintbridge.gateway import GatewayDeclined, GatewayResult, bank_reference_for
from mintbridge.models import Account, LedgerEntry, Payment, PaymentTransition
from mintbridge.services.state_machine import ALLOWED, InvalidTransition, can_transition, transition
from mintbridge.worker.settlement import process_settlement
from tests.conftest import Env, make_tenant, make_world, post_payment

STATES = ["CREATED", "PENDING", "SETTLED", "FAILED", "REFUNDED"]


class OkGateway:
    async def charge(
        self, payment_id: uuid.UUID, amount_minor: int, currency: str
    ) -> GatewayResult:
        return GatewayResult(bank_reference_for(payment_id))


class DeclineGateway:
    async def charge(
        self, payment_id: uuid.UUID, amount_minor: int, currency: str
    ) -> GatewayResult:
        raise GatewayDeclined("declined_by_bank")


# ----------------------------------------------------------------------------- state machine


def test_exactly_the_documented_transitions_are_legal() -> None:
    legal = {
        ("CREATED", "PENDING"),
        ("PENDING", "SETTLED"),
        ("PENDING", "FAILED"),
        ("SETTLED", "REFUNDED"),
    }
    for a, b in itertools.product(STATES, STATES):
        assert can_transition(a, b) == ((a, b) in legal), (a, b)
    assert set(ALLOWED) == set(STATES)


async def test_transition_function_rejects_skipping_states_and_audits(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])

    with pytest.raises(InvalidTransition):  # CREATED -> SETTLED skips PENDING
        async with env.sf() as s, s.begin():
            await transition(s, pid, "SETTLED", "test")

    async with env.sf() as s, s.begin():
        await transition(s, pid, "PENDING", "test", "picked up")
        await transition(s, pid, "FAILED", "test", "boom")
    with pytest.raises(InvalidTransition):  # terminal
        async with env.sf() as s, s.begin():
            await transition(s, pid, "PENDING", "test")

    async with env.sf() as s:
        rows = (
            await s.execute(
                select(
                    PaymentTransition.from_status,
                    PaymentTransition.to_status,
                    PaymentTransition.actor,
                )
                .where(PaymentTransition.payment_id == pid)
                .order_by(PaymentTransition.id)
            )
        ).all()
    assert rows == [
        (None, "CREATED", "api"),
        ("CREATED", "PENDING", "test"),
        ("PENDING", "FAILED", "test"),
    ]


async def test_transitions_endpoint_exposes_audit_trail(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    assert await process_settlement(env.sf, OkGateway(), pid) == "done"
    r = await env.http.get(f"/payments/{pid}/transitions", headers=w.tenant.headers)
    assert [t["to"] for t in r.json()] == ["CREATED", "PENDING", "SETTLED"]


# ----------------------------------------------------------------------------- ledger


async def _payment(env: Env, pid: uuid.UUID) -> Payment:
    async with env.sf() as s:
        return (await s.execute(select(Payment).where(Payment.id == pid))).scalar_one()


async def _balance(env: Env, acc: str) -> int:
    async with env.sf() as s:
        return int(
            (
                await s.execute(select(Account.balance_minor).where(Account.id == uuid.UUID(acc)))
            ).scalar_one()
        )


async def test_settlement_posts_balanced_entries_and_moves_money(env: Env) -> None:
    w = await make_world(env, funding=500_000)
    r = await post_payment(env, w, amount=100_000)
    pid = uuid.UUID(r.json()["id"])
    await process_settlement(env.sf, OkGateway(), pid)

    p = await _payment(env, pid)
    assert p.status == "SETTLED" and p.bank_reference == bank_reference_for(pid)
    assert await _balance(env, w.src) == 400_000
    assert await _balance(env, w.dst) == p.target_amount_minor

    async with env.sf() as s:
        entries = (
            (await s.execute(select(LedgerEntry).where(LedgerEntry.payment_id == pid)))
            .scalars()
            .all()
        )
    assert len(entries) == 4  # cross-currency: payer, fx(src), fx(tgt), payee
    for ccy in ("USD", "EUR"):
        debit = sum(e.amount_minor for e in entries if e.currency == ccy and e.direction == "DEBIT")
        credit = sum(
            e.amount_minor for e in entries if e.currency == ccy and e.direction == "CREDIT"
        )
        assert debit == credit > 0


async def test_ledger_integrity_endpoint_sums_to_zero(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    await process_settlement(env.sf, OkGateway(), pid)
    admin = await make_tenant(env, admin=True)

    rep = (await env.http.get("/ledger/integrity", headers=admin.headers)).json()
    assert rep["balanced"] is True
    assert all(v["net_minor"] == 0 for v in rep["per_currency"].values())
    assert rep["accounts_with_balance_drift"] == []

    normal = await make_tenant(env)
    assert (await env.http.get("/ledger/integrity", headers=normal.headers)).status_code == 403


async def test_duplicate_delivery_is_idempotent(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    for _ in range(3):
        await process_settlement(env.sf, OkGateway(), pid)
    async with env.sf() as s:
        n = (
            await s.execute(
                select(func.count()).select_from(LedgerEntry).where(LedgerEntry.payment_id == pid)
            )
        ).scalar_one()
    assert n == 4
    assert await _balance(env, w.src) == 1_000_000 - 10_000


async def test_concurrent_workers_on_same_payment_settle_once(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    await asyncio.gather(*(process_settlement(env.sf, OkGateway(), pid) for _ in range(10)))
    async with env.sf() as s:
        n = (
            await s.execute(
                select(func.count()).select_from(LedgerEntry).where(LedgerEntry.payment_id == pid)
            )
        ).scalar_one()
        transitions = (
            await s.execute(
                select(func.count())
                .select_from(PaymentTransition)
                .where(PaymentTransition.payment_id == pid)
            )
        ).scalar_one()
    assert n == 4 and transitions == 3  # CREATED, PENDING, SETTLED - once each


async def test_select_for_update_prevents_overdraft_under_concurrency(env: Env) -> None:
    """20 payments of 10_00 from a wallet holding exactly 10 of them, all settling at once."""
    t = await make_tenant(env)
    w = await make_world(env, tenant=t, funding=10_000, from_ccy="USD", to_ccy="USD")
    pids = []
    for _ in range(20):
        from tests.conftest import new_quote

        q = await new_quote(env, t, "USD", "USD")
        pids.append(uuid.UUID((await post_payment(env, w, amount=1_000, quote=q)).json()["id"]))
    random.shuffle(pids)
    await asyncio.gather(*(process_settlement(env.sf, OkGateway(), p) for p in pids))

    async with env.sf() as s:
        statuses = (
            (await s.execute(select(Payment.status).where(Payment.id.in_(pids)))).scalars().all()
        )
    assert statuses.count("SETTLED") == 10
    assert statuses.count("FAILED") == 10
    assert await _balance(env, w.src) == 0  # never negative (CHECK would have blown up otherwise)
    assert await _balance(env, w.dst) == 10_000
    reasons = {
        p.failure_reason for p in [await _payment(env, i) for i in pids] if p.status == "FAILED"
    }
    assert reasons == {"insufficient_funds"}


async def test_declined_payment_fails_without_touching_ledger(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    assert await process_settlement(env.sf, DeclineGateway(), pid) == "done"
    p = await _payment(env, pid)
    assert p.status == "FAILED" and p.failure_reason == "declined_by_bank"
    assert await _balance(env, w.src) == 1_000_000


async def test_refund_reverses_ledger_and_state(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w, amount=50_000)).json()["id"])
    await process_settlement(env.sf, OkGateway(), pid)
    r = await env.http.post(f"/payments/{pid}/refund", headers=w.tenant.headers)
    assert r.status_code == 200 and r.json()["status"] == "REFUNDED"
    assert await _balance(env, w.src) == 1_000_000
    assert await _balance(env, w.dst) == 0
    again = await env.http.post(f"/payments/{pid}/refund", headers=w.tenant.headers)
    assert again.status_code == 409  # REFUNDED is terminal
    from tests.conftest import new_quote

    refund_of_pending = await post_payment(
        env, w, quote=await new_quote(env, w.tenant, "USD", "EUR")
    )
    r2 = await env.http.post(
        f"/payments/{refund_of_pending.json()['id']}/refund", headers=w.tenant.headers
    )
    assert r2.status_code == 409  # cannot refund what never settled
