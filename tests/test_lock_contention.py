"""Regression test for a deadlock found by load testing.

Settling a payment locks the payer + payee accounts; creating a payment inserts a row whose
foreign keys take FOR KEY SHARE locks on the same accounts. If the ledger used plain
FOR UPDATE (which conflicts with KEY SHARE) the two flows could deadlock on opposite lock
orders. Balance updates never change the key, so FOR NO KEY UPDATE is the correct lock.
"""

import asyncio
import uuid

from mintbridge.worker.settlement import process_settlement
from tests.conftest import Env, make_world, new_quote, post_payment
from tests.test_state_machine_and_ledger import OkGateway


async def test_creating_and_settling_payments_on_same_accounts_never_deadlocks(env: Env) -> None:
    w = await make_world(env, funding=10**9)
    settle_ids: list[uuid.UUID] = []
    for _ in range(40):
        q = await new_quote(env, w.tenant, "USD", "EUR")
        settle_ids.append(uuid.UUID((await post_payment(env, w, quote=q)).json()["id"]))
    quotes = [await new_quote(env, w.tenant, "USD", "EUR") for _ in range(40)]

    results = await asyncio.gather(
        *(process_settlement(env.sf, OkGateway(), p) for p in settle_ids),
        *(post_payment(env, w, quote=q) for q in quotes),
        return_exceptions=True,
    )
    errors = [r for r in results if isinstance(r, Exception)]
    assert not errors, errors[:3]
    assert all(r.status_code == 202 for r in results[40:])  # type: ignore[union-attr]
