"""Load test: realistic payment flow.

    python -m mintbridge.cli create-client --name load --rate-limit 1000000
    API_KEY=mb_live_... locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s \
        --host http://localhost:8000 --csv loadtest/results

Each simulated user: owns a funded USD wallet + a EUR wallet, then repeatedly
  quote (POST /quotes) -> pay (POST /payments, idempotent) -> sometimes retry the same
  request (duplicate submission) -> sometimes poll GET /payments/{id}.
"""

import os
import uuid

from locust import HttpUser, between, task

API_KEY = os.environ.get("API_KEY", "")
HEADERS = {"X-API-Key": API_KEY}


class Payer(HttpUser):
    wait_time = between(0.0, 0.05)

    def on_start(self) -> None:
        self.src = self._post("/accounts", {"name": "load-src", "currency": "USD"})["id"]
        self.dst = self._post("/accounts", {"name": "load-dst", "currency": "EUR"})["id"]
        self._post(f"/accounts/{self.src}/fund", {"amount_minor": 10**11})
        self.last_payment: str | None = None

    def _post(self, path: str, body: dict) -> dict:  # type: ignore[type-arg]
        r = self.client.post(path, json=body, headers=HEADERS, name=f"setup {path.split('/')[1]}")
        r.raise_for_status()
        return r.json()  # type: ignore[no-any-return]

    @task(10)
    def pay(self) -> None:
        q = self.client.post(
            "/quotes",
            json={"from_currency": "USD", "to_currency": "EUR"},
            headers=HEADERS,
            name="POST /quotes",
        )
        if q.status_code != 201:
            return
        body = {
            "source_account_id": self.src,
            "destination_account_id": self.dst,
            "quote_id": q.json()["id"],
            "amount_minor": 1_000,
        }
        headers = {**HEADERS, "Idempotency-Key": uuid.uuid4().hex}
        r = self.client.post("/payments", json=body, headers=headers, name="POST /payments")
        if r.status_code == 202:
            self.last_payment = r.json()["id"]
            if uuid.uuid4().int % 5 == 0:  # 20%: client retries the same request
                self.client.post(
                    "/payments", json=body, headers=headers, name="POST /payments (replay)"
                )

    @task(3)
    def poll(self) -> None:
        if self.last_payment:
            self.client.get(
                f"/payments/{self.last_payment}", headers=HEADERS, name="GET /payments/{id}"
            )
