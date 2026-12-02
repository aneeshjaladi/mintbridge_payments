# Mintbridge

**A cross-border payments backend that stays correct when networks retry, workers crash and banks time out.**

Mintbridge accepts a payment in one currency, locks an FX rate, settles it asynchronously through a
(mock) bank, books it in a double-entry ledger, notifies the client with signed webhooks, and
reconciles the result against the bank's settlement file.

It is a portfolio project about the unglamorous part of payments engineering: **idempotency,
consistency, retries and failure handling**. The bank is a mock; no real money moves.

![python](https://img.shields.io/badge/python-3.12-blue) ![fastapi](https://img.shields.io/badge/FastAPI-async-009688) ![postgres](https://img.shields.io/badge/PostgreSQL-16-336791) ![tests](https://img.shields.io/badge/tests-65%20passing-brightgreen) ![license](https://img.shields.io/badge/license-MIT-lightgrey)

## Highlights

- **Exactly-once payment creation.** 100 concurrent requests with the same `Idempotency-Key` produce exactly one payment (tested).
- **Double-entry ledger** balanced per currency, with an integrity endpoint that proves every currency nets to zero.
- **At-least-once async settlement** over RabbitMQ with exponential backoff and jitter, a dead-letter queue, and idempotent workers.
- **Transactional outbox + HMAC-signed webhooks** with replay protection and retries.
- **Reconciliation job** that finds missing, mismatched and duplicate bank rows, plus a rule-based assistant that explains each one and flags low-confidence cases for a human.
- **Tested against real infrastructure**: 65 tests on real Postgres, Redis and RabbitMQ (Testcontainers), not mocks.
- **A real bug found by load testing** (a Postgres lock deadlock), reproduced with a regression test, then fixed. See [A bug the load test found](#a-bug-the-load-test-found).

## Contents

[Architecture](#architecture) · [Tech stack](#tech-stack) · [Quick start](#quick-start) · [API](#api) ·
[Design decisions](#design-decisions) · [Security and threat model](#security-and-threat-model) ·
[Testing](#testing) · [Load test](#load-test) · [Failure modes and scaling](#failure-modes-and-what-id-do-at-scale) ·
[Demo script](#demo-script) · [Project layout](#project-layout) · [Limitations](#limitations)

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /payments<br/>Idempotency-Key| API[FastAPI API]
    API -->|1 tx: idempotency row +<br/>payment + audit| PG[(PostgreSQL)]
    API <-->|quote TTL, rate limit,<br/>idempotency fast path| R[(Redis)]
    API -->|2 publish after commit<br/>202 Accepted| MQ{{RabbitMQ<br/>payments.settle}}
    MQ --> W[Settlement worker]
    W -->|bank call, no DB tx open| B[Mock bank gateway]
    W -->|settle: lock accounts,<br/>post ledger, transition| PG
    W -. timeout / 5xx .-> RQ{{retry queue<br/>per-message TTL}}
    RQ -. expires, back to .-> MQ
    W -. attempts exhausted .-> DLQ{{dead-letter queue}}
    PG -->|webhook_events outbox| D[Webhook dispatcher]
    D -->|HMAC-SHA256 + timestamp| CW[Client webhook URL]
    PG --> REC[Reconciliation job] --> REP[mismatch report] --> AST[Assistant:<br/>cause + action + review flag]
```

Two processes: the API (`uvicorn mintbridge.asgi:app`) and the worker (`python -m mintbridge.worker`).
The worker runs three loops: the settlement consumer, the webhook dispatcher, and a sweeper that
republishes payments stuck in `CREATED`.

### Payment lifecycle

```
CREATED ──► PENDING ──► SETTLED ──► REFUNDED
                   └──► FAILED
```

## Tech stack

| Layer | Choice | Why |
|---|---|---|
| Language | Python 3.12 | The service is I/O-bound (database, network), so the interpreter is not the bottleneck. |
| API | FastAPI + Pydantic v2 | Async handlers, strict input validation (important for money), automatic OpenAPI docs. |
| Database | PostgreSQL 16 (SQLAlchemy 2.0 async, Alembic) | ACID transactions, `CHECK` constraints, row-level locking and unique constraints for idempotency. |
| Cache / limits | Redis | Rate limiting, idempotency fast path, FX quotes with a TTL. |
| Queue | RabbitMQ (aio-pika) | Acks, per-message TTL, dead-letter exchanges, easy to run locally. Kafka would win at much higher scale or if an event log were needed. |
| Workers | Plain asyncio consumers (no Celery) | Every retry and ack decision is explicit and explainable. |
| Auth | API keys (SHA-256 hashed), HMAC-SHA256 webhooks | Standard for payment APIs. |
| Tests | pytest, pytest-asyncio, Testcontainers | Real Postgres, Redis and RabbitMQ. |
| Load test | Locust | Python-based; reports req/s and percentile latency. |
| Infra / CI | Docker Compose, GitHub Actions (ruff, mypy, pytest) | One-command local run; lint, types and tests on every push. |
| Observability | Structured JSON logs, Prometheus metrics | Payments need traceability. |

## Quick start

Requires Docker and Python 3.12+.

```bash
docker compose up -d --build          # postgres, redis, rabbitmq, migrations, api :8000, worker
docker compose exec api python -m mintbridge.cli create-client --name demo
```

The CLI prints the API key **once** (only its hash is stored). Then:

```bash
curl -s localhost:8000/health
curl -s -X POST localhost:8000/accounts -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
     -d '{"name":"university","currency":"USD"}'
```

Interactive docs: http://localhost:8000/docs · metrics: `/metrics` (API), `:9100` (worker) ·
RabbitMQ UI: http://localhost:15672 (guest/guest).

### Local development

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp .env.example .env
docker compose up -d postgres redis rabbitmq && alembic upgrade head
uvicorn mintbridge.asgi:app --reload                  # terminal 1
python -m mintbridge.worker                           # terminal 2
pytest -q                                             # starts its own throwaway containers
ruff check . && ruff format --check . && mypy
```

## API

All endpoints need an `X-API-Key` header. Errors look like `{"error": {"code": "...", "message": "..."}}`.

| Endpoint | Purpose |
|---|---|
| `POST /accounts`, `GET /accounts/{id}` | Wallets (one currency each) |
| `POST /accounts/{id}/fund` | Sandbox top-up; posts a balanced ledger transaction |
| `POST /quotes` | Lock an FX rate for 15 minutes |
| `POST /payments` | Create a payment. **Requires `Idempotency-Key`.** Returns `202 Accepted` |
| `GET /payments/{id}`, `GET /payments/{id}/transitions` | Status and audit trail |
| `POST /payments/{id}/refund` | `SETTLED → REFUNDED`, reverses the ledger |
| `GET /ledger/integrity` | Admin only: each currency nets to zero, no balance drift |
| `GET /health`, `GET /metrics` | Liveness and Prometheus |

Supported currencies: USD, EUR, GBP, INR, CAD, AUD, JPY (JPY has no minor unit and is handled correctly).

## Design decisions

### Money
Integer minor units everywhere (`BIGINT`). `Decimal` is used only for FX rates, converted with
round-down and per-currency exponents. Pydantic is strict: `10.5` and `"100"` are rejected, and so
are unknown fields. `CHECK (amount > 0)` constraints live in the database as well, so even a buggy
service cannot write a zero or negative payment.

### Idempotency: one payment under 100 concurrent duplicates
One DB transaction runs `INSERT ... ON CONFLICT DO NOTHING` on a unique `(client_id, key)` row. If
it wins, it creates the payment and stores the response on that row before committing.

- A second inserter of the same key **blocks on the unique index** until the first transaction
  finishes, then reads the stored row. Same request hash: replay the saved response
  (`Idempotent-Replayed: true`). Different hash: `422`.
- Key, payment and audit row commit atomically. A crash can't leave one without the others.
- If the winner **rolls back** (for example an invalid quote), the key disappears and a retry runs
  normally. Failures are deliberately not memoised.
- The request hash covers the canonical JSON of the parsed body, so whitespace and key order don't matter.
- Redis keeps a copy of completed responses as a fast path; Postgres is the source of truth.

`test_100_concurrent_duplicates_create_exactly_one_payment` fires 100 concurrent requests and asserts
one payment row, one idempotency row, 99 replays and one broker publish.

### FX quotes
Mock rates take a bounded random walk (±0.05% per tick, never more than 3% from the base rate), with
state in Redis so every API process sees the same market. A quote is a Redis key (its TTL *is* the
expiry) plus a `fx_quotes` row. On a Redis miss the DB row decides, so flushing Redis cannot void a
quote we promised to honour. A quote can back exactly one payment (`UNIQUE(payments.quote_id)`),
which prevents replaying a favourable rate.

### State machine
`mintbridge/services/state_machine.py::transition` is the only code that writes `payments.status`.
It takes a row lock, validates against the `ALLOWED` table, writes an audit row and enqueues a webhook
event, all inside the caller's transaction. A test asserts the exact set of legal transitions over
all 25 state pairs.

### Double-entry ledger
`balance = Σcredits − Σdebits`. A cross-currency payment of S → T posts four legs, balanced **per
currency** through `FX_POSITION/<ccy>` system accounts:

```
DEBIT  payer wallet     S src   |  CREDIT FX_POSITION/src  S src
DEBIT  FX_POSITION/tgt  T tgt   |  CREDIT payee wallet     T tgt
```

- The posting function refuses to write an unbalanced transaction.
- Accounts are locked in id order with `SELECT ... FOR NO KEY UPDATE`, so concurrent settlements
  serialise without lock-order deadlocks. A test settles 20 payments against a wallet that can afford
  exactly 10, all at once: exactly 10 settle, 10 fail with `insufficient_funds`, and the balance never
  goes negative.
- `UNIQUE(payment_id, kind, leg)` makes double-posting physically impossible, even from a bug.
- `GET /ledger/integrity` checks that each currency nets to zero **and** that every stored balance
  equals the balance recomputed from the entries.

### Async settlement
The API commits the payment, then publishes and returns `202`. The worker:

1. locks the payment row, moves `CREATED → PENDING`, and **commits**;
2. calls the bank with **no DB transaction open** (never hold row locks across the network);
3. settles in a second transaction: re-check status under lock, post the ledger, `→ SETTLED`.

Delivery is at-least-once, so every step is idempotent. A duplicate message for a finished payment is
acked as a no-op. Racing workers serialise on the row lock. The mock bank derives its reference from
the payment id (a real bank would receive the same idempotency key).

Failure handling:
- A **decline** is permanent: `→ FAILED` immediately.
- A **timeout or 5xx** is retried with exponential backoff and equal jitter, through a TTL'd retry
  queue that dead-letters back into the main queue.
- After `MAX_SETTLEMENT_ATTEMPTS` the payment becomes `FAILED` and the message moves to the DLQ.
- The follow-up message is published **before** acking, so a crash in between yields a duplicate
  (absorbed) rather than a lost retry.

Integration tests run all of this against a real RabbitMQ container, including the DLQ and five-fold
duplicate delivery.

### Signed webhooks
State changes insert a `webhook_events` row in the **same transaction** as the transition
(transactional outbox), so a notification cannot be lost or sent for a rolled-back change. The
dispatcher claims rows with `FOR UPDATE SKIP LOCKED` and signs every attempt with a fresh timestamp:

```
X-Mintbridge-Signature: t=<unix>,v1=hex(HMAC_SHA256(secret, "<t>.<body>"))
X-Mintbridge-Event-Id:  <uuid>      # receivers dedupe on this
```

Failed deliveries retry with backoff, then give up. `core.verify_webhook` is the reference receiver:
constant-time compare plus a 5-minute replay window.

**Ordering is not guaranteed.** A batch is delivered concurrently and retries can reorder events, so
`payment.settled` may arrive before `payment.pending` (the demo shows this happening). Receivers
should dedupe on the event id and use the `status` in the payload, or `GET /payments/{id}`, as the
source of truth rather than arrival order. Per-payment ordered delivery would need one in-flight
event per payment.

### Reconciliation and the assistant
`python -m mintbridge.recon generate-bank-file` writes a mock bank CSV from the ledger and injects four
anomalies: a payment missing from the bank file, an amount mismatch, a duplicate row, and a payment
the ledger has never seen. `... reconcile` compares the CSV with the ledger entries (not the status
column) and writes `reports/mismatches.json`. With `--explain`, each mismatch gets a structured
explanation: a likely cause (closed enum), a suggested action, a confidence, and a
`human_review_required` flag that is computed in code (low confidence or `UNKNOWN` means a human looks).

Sample output on 3,592 settled payments:

```
MISSING_IN_BANK   -> TIMING_CUTOFF            conf=0.85  review=False
AMOUNT_MISMATCH   -> FX_RATE_DIFFERENCE       conf=0.75  review=False
DUPLICATE_IN_BANK -> BANK_DUPLICATE_ROW       conf=0.90  review=False
MISSING_IN_LEDGER -> NOT_RECORDED_IN_LEDGER   conf=0.80  review=False
```

The assistant is **rule-based on purpose**: free, offline, deterministic and auditable. The `Explainer`
protocol in `mintbridge/recon/ai.py` is the seam where a model-backed explainer could be added later;
the review logic stays the same. Evaluate it with `python -m mintbridge.recon.eval` (30 labelled
synthetic mismatches).

**Caveat:** the labelled set and the rules were written by the same person, so the 100% score (27
auto-handled, 3 flagged as `UNKNOWN`, none confidently wrong) shows that the plumbing and the flagging
work. It is **not** a real-world accuracy figure. The sample above shows a weakness: the injected
generic 2% shortfall on a cross-currency payment was labelled `FX_RATE_DIFFERENCE`. That is plausible
but not provable, which is exactly what the review flag and a human are for.

## Security and threat model

**Implemented:** API keys stored only as SHA-256 hashes (keys carry 256 bits of entropy, so a fast hash
is sufficient; bcrypt/argon2 exist to protect low-entropy passwords); per-key rate limiting in Redis
(`429` + `Retry-After`); strict input validation; parameterised queries only (there is a test with a
hostile idempotency key); tenant isolation on every read; secrets redacted from structured logs
(tested); request logs never contain headers or bodies; HTTPS-only webhook URLs by default.

| Threat | Mitigation | Residual risk |
|---|---|---|
| **Replay of a payment request** | `Idempotency-Key` + body hash: the same key returns the saved result, never a second payment. Quotes are single-use. | Clients must generate unguessable keys; keys are scoped per client. |
| **Duplicate submission** (double-click, retries, 100 parallel posts) | Unique constraint + single transaction; idempotent worker and ledger; `UNIQUE(payment_id, kind, leg)` | None known on the payment path. |
| **Replay of a webhook** | Signature covers `timestamp.body`; receivers reject timestamps older than 5 minutes; event-id header for dedupe | Receivers must enforce the window and dedupe. |
| **Tampered or forged webhook** | HMAC-SHA256 with a per-client secret, constant-time comparison | The secret is stored in plaintext (the server must sign). Use KMS/envelope encryption in production; no rotation yet. |
| **API key leakage** | Hashed at rest, shown once, redacted from logs, per-key rate limit bounds the damage, tenant isolation | No revocation/rotation endpoint, no IP allow-list; a leaked key works until deleted from the DB. |
| **Webhook URL abuse (SSRF)** | URL scheme validated at client creation | Private/link-local IPs are not blocked, and the URL is not re-validated at delivery. |

## Testing

`pytest -q` runs **65 tests against real Postgres, Redis and RabbitMQ**. Testcontainers starts them, or
set `TEST_DATABASE_URL`, `TEST_REDIS_URL`, `TEST_RABBITMQ_URL`. The schema comes from the real Alembic
migrations, and a test fails if the models and migrations drift apart.

Highlights: 100-way concurrent idempotency · overdraft prevention under concurrency · duplicate and
racing worker deliveries · retry → DLQ through a real broker · webhook signing, replay and backoff ·
rate limiting · secret redaction · a deadlock regression test. CI (`.github/workflows/ci.yml`) runs
ruff, mypy, pytest and the assistant eval on every push.

### A bug the load test found
The first load test showed ~0.3% HTTP 500s on `POST /payments`: Postgres `deadlock detected`.

**Cause:** the ledger locked account rows with `SELECT ... FOR UPDATE`, which conflicts with the
`FOR KEY SHARE` lock that a concurrent payment `INSERT` takes on its foreign keys. Two transactions
touching the same pair of accounts in opposite orders deadlocked.

**Fix:** balance updates never change the key, so the right lock is `FOR NO KEY UPDATE`
(`with_for_update(key_share=True)` in SQLAlchemy). I reproduced the bug first with
`tests/test_lock_contention.py` (it failed 3 runs out of 3), applied the fix, and then the test and
the load test both passed cleanly.

## Load test

`loadtest/locustfile.py`: each simulated payer repeatedly gets a quote, creates a payment (20% of the
time immediately retrying the same request), and polls it. 40 concurrent users for 45 seconds with
almost no think time. The settlement worker was running and draining the queue.

| Endpoint | Requests | Failures | p50 | p95 | p99 |
|---|---|---|---|---|---|
| `POST /payments` | 4,131 | 0 | 190 ms | **250 ms** | 270 ms |
| `POST /payments` (idempotent replay) | 801 | 0 | 91 ms | 130 ms | 140 ms |
| `POST /quotes` | 4,143 | 0 | 140 ms | 190 ms | 210 ms |
| `GET /payments/{id}` | 1,226 | 0 | 91 ms | 120 ms | 150 ms |
| **All requests** | **10,421** | **0** | 150 ms | 230 ms | 270 ms |

**About 233 requests/s overall (about 92 payments/s created), zero failures.** Afterwards the ledger
summed to zero in both currencies (USD 7,244 entries, EUR 7,164) with no balance drift, and the worker
had settled 3,582 payments (549 failed through bank declines or exhausted retries, as designed).

How to read this honestly: two uvicorn workers, the settlement worker, Locust, and Postgres, Redis and
RabbitMQ in Docker all shared one Windows laptop, and the closed-loop generator keeps all 40 users
busy. The latencies are mostly queueing under CPU contention, not the service's floor. Treat them as a
conservative lower bound, not a capacity claim. One known cost: every request does a database lookup
to authenticate the key.

```bash
python -m mintbridge.cli create-client --name load --rate-limit 1000000
API_KEY=mb_live_... locust -f loadtest/locustfile.py --headless -u 40 -r 20 -t 45s --host http://localhost:8000
```

## Failure modes and what I'd do at scale

| Failure / limit | What happens today | At scale |
|---|---|---|
| Commit succeeds but the publish fails (dual write) | Payment stays `CREATED`; the worker's sweeper republishes after 30 s; the API still returns 202 | Transactional outbox for the queue too (same pattern as webhooks), relayed via CDC (Debezium) |
| Worker crashes mid-settlement | The unacked message is redelivered; the idempotent handler converges | Same, plus alerts on retry and DLQ depth |
| Bank timeout is ambiguous (maybe it paid) | Retry is safe: the bank reference derives from the payment id | Real bank idempotency keys plus a "query status" call before retrying |
| Retry queue with per-message TTL | RabbitMQ expires only at the queue head, so a long delay can briefly block shorter ones | One retry queue per delay tier, or a delayed-message plugin |
| DLQ messages | Payment is marked `FAILED`; the message waits in the DLQ | Replay tool, dashboards, alerts, an ops runbook |
| Funds checked only at settlement | A payment can be accepted and later fail for insufficient funds | Reserve funds (a hold entry) at creation |
| Auth is a DB lookup per request | Fine at this scale; the cheapest thing left to optimise | Short-TTL Redis or in-process cache of key → client (accept slightly delayed revocation) |
| Fixed-window rate limiter | Allows up to 2× the limit across a window boundary | Sliding window or token bucket (Lua script) |
| Redis down | Rate limiting and the quote cache fail; the API errors | Fail-open or fail-closed policy per feature; quotes already fall back to the DB |
| Single Postgres | One writer; ledger rows grow forever | Read replicas, partition `ledger_entries` by time, archive; shard per currency or tenant if write-bound |
| Hot accounts (FX position, funding) | Every cross-currency payment locks the shared `FX_POSITION` rows, so they serialise | Shard system accounts into N sub-accounts and sum them, or batch postings |
| Webhook endpoint down for hours | Backoff, then `FAILED` after 6 attempts | Longer horizon, per-endpoint circuit breaker, manual redelivery endpoint |
| Observability | JSON logs, Prometheus counters and histograms, request ids | OpenTelemetry tracing, SLO alerts on settlement latency and DLQ depth |
| Python CPU limits | The service is I/O-bound | If profiling ever shows a CPU hotspot, move that path to Go or Java; Kafka instead of RabbitMQ if an event log or far higher throughput is needed |

## Demo script

About two minutes. Start the stack first (`docker compose up -d --build`), then create two clients, one
with a webhook receiver and one admin:

```bash
docker compose exec api python -m mintbridge.cli create-client --name demo --webhook-url http://host.docker.internal:9000/hook
docker compose exec api python -m mintbridge.cli create-client --name ops --admin
API_KEY=<demo key> WEBHOOK_SECRET=<webhook secret> ADMIN_KEY=<ops key> python scripts/demo.py
```

The script walks through: wallets and funding → FX quote → payment `202` → same-key retry returns the
same payment → same key with a different amount returns `422` → async settlement with its audit trail →
**signed webhooks arriving at a local receiver and verifying** → balances → refund → ledger integrity
(every currency nets to zero). Typical output:

```
== 4. Network retry with the SAME key -> same payment, no double charge
    202 same id=True replayed=true
== 5. Same key, DIFFERENT amount -> 422
    422 idempotency_key_reuse
== 6. Worker settles it asynchronously
    webhook  payment.pending    signature VALID
    final status=SETTLED bank_reference=BNK-2A8DB42DC36A
    audit: None -> CREATED  by api
    audit: CREATED -> PENDING  by worker
    audit: PENDING -> SETTLED  by worker
    webhook  payment.settled    signature VALID
== 9. Ledger integrity
    balanced=True drift=[]
```

Then show reconciliation and the assistant evaluation:

```bash
python -m mintbridge.recon generate-bank-file     # reports/bank.csv with 4 injected anomalies
python -m mintbridge.recon reconcile --explain    # finds all 4, explains each, flags low confidence
python -m mintbridge.recon.eval                   # the 30-case assistant evaluation
```

Talk track: *"Everything that can go wrong with a payment is a retry, a duplicate or a crash. The
design makes each of those safe, and the tests prove it against real infrastructure."*

## Project layout

```
mintbridge/
  api/          routes, auth and rate-limit dependencies
  services/     payments (idempotency), fx, ledger, state_machine
  worker/       settlement consumer, webhook dispatcher, process entrypoint
  recon/        reconciliation job, rule-based assistant, eval, synthetic dataset
  models.py     SQLAlchemy schema           queue.py   RabbitMQ topology + publisher
  gateway.py    mock bank                   core.py    logging, metrics, key hashing, webhook signing
alembic/        migrations                  tests/     65 tests, real containers
loadtest/       Locust                      scripts/   demo
data/           labelled mismatch set       .github/   CI
```

## Limitations

- **No cloud deployment.** `docker compose up` is the supported way to run it. Nothing is deployed to AWS or Render.
- No key rotation or revocation API, no SSRF IP filtering, and webhook secrets are stored in plaintext (see the threat model).
- The assistant is rule-based and its evaluation set is synthetic (see the caveat above).
- Authorization is per API key only; there is no user or role model.

## License

MIT, see [LICENSE](LICENSE).
