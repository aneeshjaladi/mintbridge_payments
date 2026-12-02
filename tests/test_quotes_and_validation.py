import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import text, update
from sqlalchemy.exc import IntegrityError

from mintbridge.models import FxQuote
from mintbridge.money import convert_minor
from tests.conftest import Env, make_tenant, make_world, new_quote, payment_body, post_payment

# ----------------------------------------------------------------------------- money


def test_convert_minor_rounds_down_and_handles_exponents() -> None:
    assert convert_minor(10_000, Decimal("0.92"), "USD", "EUR") == 9_200  # $100 -> EUR 92.00
    assert convert_minor(10_000, Decimal("151"), "USD", "JPY") == 15_100  # JPY has no minor unit
    assert convert_minor(999, Decimal("0.92"), "USD", "EUR") == 919  # 9.1908 -> round DOWN, not 920
    assert convert_minor(1, Decimal("0.5"), "USD", "EUR") == 0


# ----------------------------------------------------------------------------- quotes


async def test_quote_is_cached_in_redis_with_ttl_and_persisted(env: Env) -> None:
    w = await make_world(env)
    ttl = await env.redis.ttl(f"quote:{w.quote}")
    assert 0 < ttl <= env.settings.quote_ttl_seconds
    async with env.sf() as s:
        q = await s.get(FxQuote, uuid.UUID(w.quote))
    assert q is not None and q.rate > 0
    assert timedelta(minutes=14) < q.expires_at - datetime.now(UTC) <= timedelta(minutes=15)


async def test_rate_random_walk_stays_bounded(env: Env) -> None:
    t = await make_tenant(env)
    rates = []
    for _ in range(30):
        r = await env.http.post(
            "/quotes", json={"from_currency": "USD", "to_currency": "INR"}, headers=t.headers
        )
        rates.append(Decimal(r.json()["rate"]))
    assert all(
        Decimal("83.2") * Decimal("0.93") < x < Decimal("83.2") * Decimal("1.07") for x in rates
    )
    assert len(set(rates)) > 1  # it actually moves


async def test_expired_quote_is_rejected(env: Env) -> None:
    w = await make_world(env)
    async with env.sf() as s, s.begin():
        await s.execute(
            update(FxQuote)
            .where(FxQuote.id == uuid.UUID(w.quote))
            .values(expires_at=datetime.now(UTC) - timedelta(seconds=1))
        )
    await env.redis.delete(f"quote:{w.quote}")  # what TTL expiry does
    r = await post_payment(env, w)
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_quote"


async def test_db_is_authoritative_when_redis_is_flushed(env: Env) -> None:
    w = await make_world(env)
    await env.redis.delete(f"quote:{w.quote}")
    assert (await post_payment(env, w)).status_code == 202


async def test_unknown_and_foreign_quotes_are_rejected(env: Env) -> None:
    w = await make_world(env)
    assert (await post_payment(env, w, quote=str(uuid.uuid4()))).status_code == 422
    other = await make_tenant(env)
    foreign = await new_quote(env, other, "USD", "EUR")
    assert (await post_payment(env, w, quote=foreign)).status_code == 422


async def test_quote_is_single_use(env: Env) -> None:
    w = await make_world(env)
    assert (await post_payment(env, w)).status_code == 202
    r = await post_payment(env, w)  # new idempotency key, same quote
    assert r.status_code == 409 and r.json()["error"]["code"] == "quote_already_used"


async def test_currency_pair_must_match_quote(env: Env) -> None:
    w = await make_world(env)
    t = w.tenant
    gbp = (
        await env.http.post("/accounts", json={"name": "x", "currency": "GBP"}, headers=t.headers)
    ).json()["id"]
    body = payment_body(w) | {"destination_account_id": gbp}
    r = await env.http.post(
        "/payments", json=body, headers={**t.headers, "Idempotency-Key": "k" + uuid.uuid4().hex}
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "currency_mismatch"


async def test_cannot_spend_from_someone_elses_account(env: Env) -> None:
    victim = await make_world(env)
    attacker = await make_tenant(env)
    q = await new_quote(env, attacker, "USD", "EUR")
    body = payment_body(victim, quote=q)
    r = await env.http.post(
        "/payments",
        json=body,
        headers={**attacker.headers, "Idempotency-Key": "a" + uuid.uuid4().hex},
    )
    assert r.status_code == 404


# ----------------------------------------------------------------------------- validation


@pytest.mark.parametrize(
    "mutation",
    [
        {"amount_minor": 0},
        {"amount_minor": -5},
        {"amount_minor": 10.5},  # floats are never money
        {"amount_minor": "100"},  # no silent string coercion
        {"amount_minor": 10**13},
        {"source_account_id": "not-a-uuid"},
        {"surprise": "field"},  # unknown fields rejected
    ],
)
async def test_input_validation_rejects_bad_payment_bodies(env: Env, mutation: dict) -> None:  # type: ignore[type-arg]
    w = await make_world(env)
    body = payment_body(w) | mutation
    r = await env.http.post(
        "/payments", json=body, headers={**w.tenant.headers, "Idempotency-Key": uuid.uuid4().hex}
    )
    assert r.status_code == 422


async def test_unsupported_currency_rejected(env: Env) -> None:
    t = await make_tenant(env)
    r = await env.http.post("/accounts", json={"name": "x", "currency": "XXX"}, headers=t.headers)
    assert r.status_code == 422


async def test_db_check_constraints_block_non_positive_amounts(env: Env) -> None:
    """Defence in depth: even a buggy service can't write a zero/negative payment."""
    w = await make_world(env)
    for amount in (0, -1):
        with pytest.raises(IntegrityError):
            async with env.sf() as s, s.begin():
                await s.execute(
                    text(
                        "INSERT INTO payments (id, client_id, source_account_id, destination_account_id, quote_id,"
                        " source_currency, target_currency, source_amount_minor, target_amount_minor, fx_rate, status)"
                        " VALUES (:id, :c, :s, :d, :q, 'USD', 'EUR', :a, 10, 1, 'CREATED')"
                    ),
                    {
                        "id": uuid.uuid4(),
                        "c": w.tenant.client_id,
                        "s": uuid.UUID(w.src),
                        "d": uuid.UUID(w.dst),
                        "q": uuid.UUID(await new_quote(env, w.tenant, "USD", "EUR")),
                        "a": amount,
                    },
                )
