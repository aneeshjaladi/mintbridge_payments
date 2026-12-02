"""Admin CLI.   python -m mintbridge.cli create-client --name demo --webhook-url http://...
The plaintext API key is printed ONCE; only its SHA-256 is stored."""

import argparse
import asyncio
import secrets
from urllib.parse import urlparse

from mintbridge.config import get_settings
from mintbridge.core import generate_api_key, make_engine, make_session_factory
from mintbridge.models import ApiClient


def validate_webhook_url(url: str, allow_insecure: bool) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        raise ValueError("webhook URL must be http(s)")
    if parsed.scheme == "http" and not allow_insecure:
        raise ValueError("webhook URL must be https (set ALLOW_INSECURE_WEBHOOKS=true for dev)")


async def create_client(
    name: str,
    webhook_url: str | None = None,
    admin: bool = False,
    rate_limit: int = 120,
) -> tuple[str, str | None]:
    settings = get_settings()
    if webhook_url:
        validate_webhook_url(webhook_url, settings.allow_insecure_webhooks)
    plaintext, prefix, key_hash = generate_api_key()
    secret = "whsec_" + secrets.token_urlsafe(24) if webhook_url else None
    engine = make_engine(settings)
    async with make_session_factory(engine)() as s, s.begin():
        s.add(
            ApiClient(
                name=name,
                key_prefix=prefix,
                key_hash=key_hash,
                webhook_url=webhook_url,
                webhook_secret=secret,
                is_admin=admin,
                rate_limit_per_minute=rate_limit,
            )
        )
    await engine.dispose()
    return plaintext, secret


def main() -> None:
    p = argparse.ArgumentParser(prog="mintbridge.cli")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create-client")
    c.add_argument("--name", required=True)
    c.add_argument("--webhook-url")
    c.add_argument("--admin", action="store_true")
    c.add_argument("--rate-limit", type=int, default=120)
    args = p.parse_args()
    key, secret = asyncio.run(
        create_client(args.name, args.webhook_url, args.admin, args.rate_limit)
    )
    print(f"API key (store it now, it is not recoverable): {key}")
    if secret:
        print(f"Webhook signing secret: {secret}")


if __name__ == "__main__":
    main()
