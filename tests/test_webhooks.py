import json
import time
import uuid

import httpx
from sqlalchemy import select, update

from mintbridge.core import sign_webhook, verify_webhook
from mintbridge.models import WebhookEvent
from mintbridge.worker.settlement import process_settlement
from mintbridge.worker.webhooks import deliver_due
from tests.conftest import Env, make_tenant, make_world, post_payment
from tests.test_state_machine_and_ledger import OkGateway

SECRET = "whsec_unit"


def test_signature_roundtrip_and_tamper_detection() -> None:
    body = b'{"a":1}'
    ts = int(time.time())
    header = sign_webhook(SECRET, ts, body)
    assert verify_webhook(SECRET, header, body)
    assert not verify_webhook(SECRET, header, b'{"a":2}')  # body tampered
    assert not verify_webhook("other-secret", header, body)  # wrong key
    forged = header.replace(f"t={ts}", f"t={ts + 1}")
    assert not verify_webhook(SECRET, forged, body)  # timestamp is inside the MAC
    for junk in ("", "v1=abc", "t=x,v1=y", "garbage"):
        assert not verify_webhook(SECRET, junk, body)


def test_replayed_old_signature_is_rejected() -> None:
    body = b"{}"
    old = int(time.time()) - 3600
    header = sign_webhook(SECRET, old, body)
    assert not verify_webhook(SECRET, header, body, tolerance_seconds=300)  # replay window
    assert verify_webhook(SECRET, header, body, tolerance_seconds=300, now=old + 10)


async def _setup(env: Env):  # type: ignore[no-untyped-def]
    t = await make_tenant(env, webhook_url="http://client.example/hook")
    w = await make_world(env, tenant=t)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    await process_settlement(env.sf, OkGateway(), pid)  # CREATED, PENDING, SETTLED events
    return t, pid


async def _make_due(env: Env, client_id: uuid.UUID) -> None:
    """Skip waiting for backoff: mark every pending event of this tenant as due now."""
    async with env.sf() as s, s.begin():
        await s.execute(
            update(WebhookEvent)
            .where(WebhookEvent.client_id == client_id, WebhookEvent.status == "PENDING")
            .values(next_attempt_at=WebhookEvent.created_at)
        )


async def test_events_written_in_same_transaction_as_state_changes(env: Env) -> None:
    t, pid = await _setup(env)
    async with env.sf() as s:
        types = (
            (
                await s.execute(
                    select(WebhookEvent.event_type)
                    .where(WebhookEvent.payment_id == pid)
                    .order_by(WebhookEvent.created_at)
                )
            )
            .scalars()
            .all()
        )
    assert sorted(types) == ["payment.pending", "payment.settled"]


async def test_no_events_when_client_has_no_webhook(env: Env) -> None:
    w = await make_world(env)
    pid = uuid.UUID((await post_payment(env, w)).json()["id"])
    await process_settlement(env.sf, OkGateway(), pid)
    async with env.sf() as s:
        assert (
            await s.execute(select(WebhookEvent).where(WebhookEvent.payment_id == pid))
        ).first() is None


async def test_delivery_is_signed_and_marked_delivered(env: Env) -> None:
    t, pid = await _setup(env)
    received: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        received.append(req)
        return httpx.Response(200)

    await _make_due(env, t.client_id)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        while await deliver_due(env.sf, http, env.settings):
            pass
    mine = [r for r in received if json.loads(r.content)["data"]["payment_id"] == str(pid)]
    assert len(mine) == 2
    for r in mine:
        assert verify_webhook(
            t.webhook_secret or "", r.headers["x-mintbridge-signature"], r.content
        )
        assert r.headers["x-mintbridge-event-id"]
    async with env.sf() as s:
        statuses = (
            (await s.execute(select(WebhookEvent.status).where(WebhookEvent.payment_id == pid)))
            .scalars()
            .all()
        )
    assert set(statuses) == {"DELIVERED"}


async def test_failed_delivery_backs_off_then_gives_up(env: Env) -> None:
    t, pid = await _setup(env)
    hits = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal hits
        if json.loads(req.content)["data"]["payment_id"] == str(pid):
            hits += 1
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        for attempt in range(1, env.settings.webhook_max_attempts + 1):
            await _make_due(env, t.client_id)
            await deliver_due(env.sf, http, env.settings, batch=100)
            async with env.sf() as s:
                ev = (
                    await s.execute(
                        select(WebhookEvent).where(WebhookEvent.payment_id == pid).limit(1)
                    )
                ).scalar_one()
            assert ev.attempts == attempt
            if attempt < env.settings.webhook_max_attempts:
                assert ev.status == "PENDING" and ev.last_error == "http_500"
    assert ev.status == "FAILED"
    assert hits >= env.settings.webhook_max_attempts


async def test_backoff_pushes_next_attempt_into_the_future(env: Env) -> None:
    t, pid = await _setup(env)
    await _make_due(env, t.client_id)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: httpx.Response(503))
    ) as http:
        await deliver_due(env.sf, http, env.settings, batch=100)
    async with env.sf() as s:
        ev = (
            await s.execute(select(WebhookEvent).where(WebhookEvent.payment_id == pid).limit(1))
        ).scalar_one()
        assert ev.next_attempt_at.timestamp() > time.time()
