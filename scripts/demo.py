"""Interactive product demo (~2 minutes). See README -> "Demo script".

    API_KEY=...  ADMIN_KEY=...  WEBHOOK_SECRET=...  python scripts/demo.py

The client behind API_KEY must have been created with --webhook-url http://localhost:9000/hook
so the demo can show signed webhooks arriving and being verified.
"""

import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

from mintbridge.core import verify_webhook

BASE = os.environ.get("BASE_URL", "http://localhost:8000")
KEY, ADMIN, SECRET = (
    os.environ["API_KEY"],
    os.environ.get("ADMIN_KEY"),
    os.environ["WEBHOOK_SECRET"],
)
H = {"X-API-Key": KEY}
received: list[str] = []


class Hook(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        ok = verify_webhook(SECRET, self.headers["X-Mintbridge-Signature"], body)
        evt = json.loads(body)["type"]
        received.append(evt)
        print(f"    webhook  {evt:<18} signature {'VALID' if ok else 'INVALID'}")
        self.send_response(200 if ok else 400)
        self.end_headers()

    def log_message(self, *_: object) -> None: ...


def step(title: str) -> None:
    print(f"\n== {title}")


def main() -> None:
    threading.Thread(target=HTTPServer(("0.0.0.0", 9000), Hook).serve_forever, daemon=True).start()  # noqa: S104
    c = httpx.Client(base_url=BASE, headers=H, timeout=30)

    step("1. Accounts: a USD payer (funded $5,000) and a EUR payee")
    src = c.post("/accounts", json={"name": "university", "currency": "USD"}).json()["id"]
    dst = c.post("/accounts", json={"name": "supplier", "currency": "EUR"}).json()["id"]
    c.post(f"/accounts/{src}/fund", json={"amount_minor": 500_000})

    step("2. Lock an FX quote (15-minute TTL, Redis + DB)")
    q = c.post("/quotes", json={"from_currency": "USD", "to_currency": "EUR"}).json()
    print(f"    1 USD = {q['rate']} EUR, expires {q['expires_at']}")

    step("3. Pay $1,000 with an Idempotency-Key -> 202 Accepted")
    body = {
        "source_account_id": src,
        "destination_account_id": dst,
        "quote_id": q["id"],
        "amount_minor": 100_000,
    }
    idem = {"Idempotency-Key": uuid.uuid4().hex}
    r1 = c.post("/payments", json=body, headers=idem)
    pid = r1.json()["id"]
    print(
        f"    {r1.status_code} status={r1.json()['status']} target={r1.json()['target_amount_minor']} (EUR minor units)"
    )

    step("4. Network retry with the SAME key -> same payment, no double charge")
    r2 = c.post("/payments", json=body, headers=idem)
    print(
        f"    {r2.status_code} same id={r2.json()['id'] == pid} replayed={r2.headers.get('idempotent-replayed')}"
    )

    step("5. Same key, DIFFERENT amount -> 422")
    r3 = c.post("/payments", json=body | {"amount_minor": 1}, headers=idem)
    print(f"    {r3.status_code} {r3.json()['error']['code']}")

    step("6. Worker settles it asynchronously (mock bank may fail/time out; we retry with backoff)")
    for _ in range(60):
        p = c.get(f"/payments/{pid}").json()
        if p["status"] in ("SETTLED", "FAILED"):
            break
        time.sleep(0.5)
    print(
        f"    final status={p['status']} bank_reference={p['bank_reference']} reason={p['failure_reason']}"
    )
    for t in c.get(f"/payments/{pid}/transitions").json():
        print(f"    audit: {t['from']} -> {t['to']}  by {t['actor']}")
    time.sleep(3)  # let the webhook dispatcher drain

    if p["status"] == "SETTLED":
        step("7. Balances (double-entry ledger moved the money)")
        print(f"    payer USD minor: {c.get(f'/accounts/{src}').json()['balance_minor']}")
        print(f"    payee EUR minor: {c.get(f'/accounts/{dst}').json()['balance_minor']}")
        step("8. Refund -> SETTLED -> REFUNDED, ledger reversed")
        print(f"    {c.post(f'/payments/{pid}/refund').json()['status']}")

    if ADMIN:
        step("9. Ledger integrity: every currency sums to zero, no balance drift")
        rep = httpx.get(f"{BASE}/ledger/integrity", headers={"X-API-Key": ADMIN}, timeout=30).json()
        print(f"    balanced={rep['balanced']} drift={rep['accounts_with_balance_drift']}")
        for ccy, v in rep["per_currency"].items():
            print(f"    {ccy}: net={v['net_minor']} over {v['entries']} entries")

    step("10. Reconciliation (run separately)")
    print(
        "    python -m mintbridge.recon generate-bank-file && python -m mintbridge.recon reconcile --explain"
    )
    print(f"\nWebhooks received: {received}")


if __name__ == "__main__":
    main()
