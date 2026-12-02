import asyncio
import uuid

from sqlalchemy import func, select

from mintbridge.models import IdempotencyKey, Payment
from tests.conftest import Env, make_world, payment_body, post_payment


async def _count(env: Env, model, **filters) -> int:  # type: ignore[no-untyped-def]
    async with env.sf() as s:
        stmt = select(func.count()).select_from(model)
        for k, v in filters.items():
            stmt = stmt.where(getattr(model, k) == v)
        return int((await s.execute(stmt)).scalar_one())


async def test_same_key_same_body_returns_saved_response(env: Env) -> None:
    w = await make_world(env)
    key = uuid.uuid4().hex
    r1 = await post_payment(env, w, key=key)
    r2 = await post_payment(env, w, key=key)
    assert r1.status_code == r2.status_code == 202
    assert r1.json() == r2.json()
    assert "idempotent-replayed" not in r1.headers
    assert r2.headers["idempotent-replayed"] == "true"
    assert await _count(env, Payment, client_id=w.tenant.client_id) == 1


async def test_same_key_different_body_is_422(env: Env) -> None:
    w = await make_world(env)
    key = uuid.uuid4().hex
    assert (await post_payment(env, w, amount=10_000, key=key)).status_code == 202
    r = await post_payment(env, w, amount=10_001, key=key)
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "idempotency_key_reuse"


async def test_idempotency_key_header_is_required(env: Env) -> None:
    w = await make_world(env)
    r = await env.http.post("/payments", json=payment_body(w), headers=w.tenant.headers)
    assert r.status_code == 422


async def test_keys_are_scoped_per_client(env: Env) -> None:
    w1, w2 = await make_world(env), await make_world(env)
    key = "shared-key"
    assert (await post_payment(env, w1, key=key)).status_code == 202
    r = await post_payment(env, w2, key=key)
    assert r.status_code == 202
    assert "idempotent-replayed" not in r.headers


async def test_100_concurrent_duplicates_create_exactly_one_payment(env: Env) -> None:
    w = await make_world(env)
    key = "concurrent-" + uuid.uuid4().hex
    published_before = len(env.publisher.settlements)

    responses = await asyncio.gather(*(post_payment(env, w, key=key) for _ in range(100)))

    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["id"] for r in responses}) == 1  # everyone got the same payment
    assert await _count(env, Payment, client_id=w.tenant.client_id) == 1  # exactly one row
    assert await _count(env, IdempotencyKey, client_id=w.tenant.client_id, key=key) == 1
    replays = [r for r in responses if r.headers.get("idempotent-replayed") == "true"]
    assert len(replays) == 99
    assert len(env.publisher.settlements) - published_before == 1  # published exactly once


async def test_failed_request_is_not_memoised(env: Env) -> None:
    """A validation failure rolls back the key row, so the client can fix and retry."""
    w = await make_world(env)
    key = uuid.uuid4().hex
    bad = await env.http.post(
        "/payments",
        json=payment_body(w, quote=str(uuid.uuid4())),
        headers={**w.tenant.headers, "Idempotency-Key": key},
    )
    assert bad.status_code == 422
    assert await _count(env, IdempotencyKey, client_id=w.tenant.client_id, key=key) == 0
    good = await post_payment(env, w, key=key)
    assert good.status_code == 202


async def test_publish_failure_still_accepts_payment(env: Env) -> None:
    w = await make_world(env)
    env.publisher.fail = True
    try:
        r = await post_payment(env, w)
    finally:
        env.publisher.fail = False
    assert r.status_code == 202  # durably accepted; the worker's sweeper will publish it
    assert (await env.http.get(f"/payments/{r.json()['id']}", headers=w.tenant.headers)).json()[
        "status"
    ] == "CREATED"
