import io
import json
import logging
import uuid

from sqlalchemy import text

from mintbridge.core import JsonFormatter, hash_api_key, redact
from tests.conftest import Env, make_tenant, make_world, post_payment


async def test_missing_and_invalid_api_keys_are_401(env: Env) -> None:
    assert (await env.http.get(f"/accounts/{uuid.uuid4()}")).status_code == 401
    r = await env.http.get(f"/accounts/{uuid.uuid4()}", headers={"X-API-Key": "mb_live_nope"})
    assert r.status_code == 401 and r.json()["error"]["code"] == "invalid_api_key"


async def test_api_keys_are_stored_hashed_only(env: Env) -> None:
    t = await make_tenant(env)
    async with env.sf() as s:
        rows = (
            await s.execute(
                text("SELECT row_to_json(c)::text FROM api_clients c WHERE id = :i"),
                {"i": t.client_id},
            )
        ).scalar_one()
    assert t.key not in rows  # plaintext key appears nowhere in the row
    assert hash_api_key(t.key) in rows
    assert len(hash_api_key(t.key)) == 64


async def test_rate_limit_per_key_returns_429_with_retry_after(env: Env) -> None:
    limited = await make_tenant(env, rate_limit=5)
    other = await make_tenant(env, rate_limit=5)
    url = f"/accounts/{uuid.uuid4()}"
    codes = [(await env.http.get(url, headers=limited.headers)).status_code for _ in range(8)]
    assert codes[:5] == [404] * 5 and codes[5:] == [429] * 3
    r = await env.http.get(url, headers=limited.headers)
    assert r.status_code == 429 and 0 < int(r.headers["retry-after"]) <= 60
    assert r.headers["x-ratelimit-remaining"] == "0"
    assert (
        await env.http.get(url, headers=other.headers)
    ).status_code == 404  # independent budgets


async def test_tenant_isolation_on_reads(env: Env) -> None:
    w = await make_world(env)
    pid = (await post_payment(env, w)).json()["id"]
    intruder = await make_tenant(env)
    assert (await env.http.get(f"/payments/{pid}", headers=intruder.headers)).status_code == 404
    assert (await env.http.get(f"/accounts/{w.src}", headers=intruder.headers)).status_code == 404


async def test_sql_injection_attempts_are_inert(env: Env) -> None:
    w = await make_world(env)
    evil = "x'; DROP TABLE payments; --"
    r = await env.http.post(
        "/payments",
        json={
            "source_account_id": w.src,
            "destination_account_id": w.dst,
            "quote_id": w.quote,
            "amount_minor": 100,
        },
        headers={**w.tenant.headers, "Idempotency-Key": evil},
    )
    assert r.status_code == 202  # key is just a bound parameter
    async with env.sf() as s:
        assert (await s.execute(text("SELECT count(*) FROM payments"))).scalar_one() > 0


def test_logs_never_contain_secrets() -> None:
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(JsonFormatter())
    lg = logging.getLogger("secret-test")
    lg.handlers[:] = [handler]
    lg.setLevel(logging.INFO)
    key = "mb_live_" + "A" * 43
    lg.info(
        f"auth with {key}",
        extra={
            "ctx": {"api_key": key, "headers": {"Authorization": "Bearer x"}, "ok": 1, "note": key}
        },
    )
    line = json.loads(buf.getvalue())
    assert key not in buf.getvalue()
    assert (
        line["api_key"] == "***" and line["headers"] == {"Authorization": "***"} and line["ok"] == 1
    )
    assert redact({"webhook_secret": "s", "n": [{"password": "p"}]}) == {
        "webhook_secret": "***",
        "n": [{"password": "***"}],
    }


async def test_request_logging_omits_headers_and_bodies(env: Env, caplog) -> None:  # type: ignore[no-untyped-def]
    t = await make_tenant(env)
    with caplog.at_level(logging.INFO, logger="mintbridge.api"):
        await env.http.get(f"/accounts/{uuid.uuid4()}", headers=t.headers)
    assert caplog.records and t.key not in caplog.text
