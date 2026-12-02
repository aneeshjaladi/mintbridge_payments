"""Mock bank settlement file generation + reconciliation against the ledger."""

import csv
import json
import random
import uuid
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.gateway import bank_reference_for
from mintbridge.models import LedgerEntry, Payment

CSV_FIELDS = ["bank_reference", "payment_id", "amount_minor", "currency", "settled_at", "memo"]

MISSING_IN_BANK = "MISSING_IN_BANK"
MISSING_IN_LEDGER = "MISSING_IN_LEDGER"
AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
DUPLICATE_IN_BANK = "DUPLICATE_IN_BANK"


BANK_CUTOFF_HOUR_UTC = 17  # the bank's daily file cuts off at 17:00 UTC


def minutes_before_cutoff(settled_at: datetime) -> int:
    """Minutes between settlement and the NEXT bank cut-off (small => likely next day's file)."""
    cutoff = settled_at.astimezone(UTC).replace(
        hour=BANK_CUTOFF_HOUR_UTC, minute=0, second=0, microsecond=0
    )
    if cutoff < settled_at:
        cutoff += timedelta(days=1)
    return int((cutoff - settled_at).total_seconds() // 60)


@dataclass
class LedgerRow:
    payment_id: str
    amount_minor: int  # what we debited the payer (source currency)
    currency: str
    status: str
    bank_reference: str | None
    settled_at: datetime
    cross_currency: bool
    fx_rate: str


@dataclass
class Mismatch:
    type: str
    payment_id: str
    bank_reference: str | None = None
    ledger_amount_minor: int | None = None
    bank_amount_minor: int | None = None
    currency: str | None = None
    details: dict[str, Any] = field(default_factory=dict)


async def load_ledger(sf: async_sessionmaker[AsyncSession]) -> dict[str, LedgerRow]:
    """Ground truth = ledger entries (not the payments.status column): the SETTLEMENT payer-debit
    leg of each payment that reached SETTLED (REFUNDED payments were settled at the bank too)."""
    async with sf() as s:
        rows = (
            await s.execute(
                select(Payment, LedgerEntry)
                .join(LedgerEntry, LedgerEntry.payment_id == Payment.id)
                .where(
                    LedgerEntry.kind == "SETTLEMENT",
                    LedgerEntry.leg == 1,
                    Payment.status.in_(("SETTLED", "REFUNDED")),
                )
                .order_by(LedgerEntry.id)
            )
        ).all()
    return {
        str(p.id): LedgerRow(
            str(p.id),
            e.amount_minor,
            e.currency,
            p.status,
            p.bank_reference,
            e.created_at,
            p.source_currency != p.target_currency,
            str(p.fx_rate),
        )
        for p, e in rows
    }


def write_bank_file(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        w.writerows(rows)


def generate_bank_file(
    ledger: dict[str, LedgerRow],
    path: Path,
    rng: random.Random | None = None,
    inject_anomalies: bool = True,
) -> list[dict[str, str]]:
    """Writes the bank's view of yesterday's settlements. Returns the anomalies injected
    (ground truth for tests): a missing payment, an amount mismatch, a duplicate and an
    unknown extra row."""
    rng = rng or random.Random(7)  # noqa: S311
    rows: list[dict[str, Any]] = [
        {
            "bank_reference": r.bank_reference or bank_reference_for(uuid.UUID(r.payment_id)),
            "payment_id": r.payment_id,
            "amount_minor": r.amount_minor,
            "currency": r.currency,
            "settled_at": r.settled_at.isoformat(),
            "memo": "",
        }
        for r in ledger.values()
    ]
    injected: list[dict[str, str]] = []
    if inject_anomalies and len(rows) >= 4:
        victims = rng.sample(range(len(rows)), 3)
        missing, wrong, dup = (rows[i] for i in victims)
        injected.append({"type": MISSING_IN_BANK, "payment_id": str(missing["payment_id"])})
        injected.append({"type": AMOUNT_MISMATCH, "payment_id": str(wrong["payment_id"])})
        injected.append({"type": DUPLICATE_IN_BANK, "payment_id": str(dup["payment_id"])})
        wrong["amount_minor"] = max(
            1, int(wrong["amount_minor"]) - max(1, int(wrong["amount_minor"]) // 50)
        )
        wrong["memo"] = "ADJ"
        rows.append(dict(dup))  # exact duplicate row
        rows.remove(missing)
        ghost = uuid.uuid4()
        rows.append(
            {
                "bank_reference": bank_reference_for(ghost),
                "payment_id": str(ghost),
                "amount_minor": rng.randrange(1_000, 500_000),
                "currency": "USD",
                "settled_at": datetime.now(UTC).isoformat(),
                "memo": "",
            }
        )
        injected.append({"type": MISSING_IN_LEDGER, "payment_id": str(ghost)})
    write_bank_file(path, rows)
    return injected


def read_bank_file(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def reconcile(bank_rows: list[dict[str, str]], ledger: dict[str, LedgerRow]) -> list[Mismatch]:
    """Pure function: bank rows vs ledger -> mismatches."""
    out: list[Mismatch] = []
    by_id: dict[str, list[dict[str, str]]] = {}
    for row in bank_rows:
        by_id.setdefault(row["payment_id"], []).append(row)

    for pid, rows in by_id.items():
        first = rows[0]
        bank_amt = int(first["amount_minor"])
        led = ledger.get(pid)
        if led is None:
            out.append(
                Mismatch(
                    MISSING_IN_LEDGER,
                    pid,
                    first["bank_reference"],
                    None,
                    bank_amt,
                    first["currency"],
                    {"bank_memo": first.get("memo", ""), "bank_settled_at": first["settled_at"]},
                )
            )
            continue
        if len(rows) > 1:
            out.append(
                Mismatch(
                    DUPLICATE_IN_BANK,
                    pid,
                    first["bank_reference"],
                    led.amount_minor,
                    bank_amt,
                    led.currency,
                    {
                        "row_count": len(rows),
                        "rows_identical": all(r == rows[0] for r in rows),
                        "bank_memo": first.get("memo", ""),
                    },
                )
            )
        if bank_amt != led.amount_minor or first["currency"] != led.currency:
            out.append(
                Mismatch(
                    AMOUNT_MISMATCH,
                    pid,
                    first["bank_reference"],
                    led.amount_minor,
                    bank_amt,
                    led.currency,
                    {
                        "bank_currency": first["currency"],
                        "difference_minor": bank_amt - led.amount_minor,
                        "cross_currency": led.cross_currency,
                        "ledger_fx_rate": led.fx_rate,
                        "bank_memo": first.get("memo", ""),
                    },
                )
            )

    for pid, led in ledger.items():
        if pid not in by_id:
            out.append(
                Mismatch(
                    MISSING_IN_BANK,
                    pid,
                    led.bank_reference,
                    led.amount_minor,
                    None,
                    led.currency,
                    {
                        "payment_status": led.status,
                        "ledger_settled_at": led.settled_at.isoformat(),
                        "bank_cutoff_utc": f"{BANK_CUTOFF_HOUR_UTC:02d}:00",
                        "minutes_before_cutoff": minutes_before_cutoff(led.settled_at),
                    },
                )
            )
    return out


def write_report(
    mismatches: list[Mismatch], path: Path, bank_rows: int, ledger_rows: int
) -> dict[str, Any]:
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "bank_rows": bank_rows,
        "ledger_rows": ledger_rows,
        "mismatch_count": len(mismatches),
        "by_type": dict(Counter(m.type for m in mismatches)),
        "mismatches": [asdict(m) for m in mismatches],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, default=str))
    return report
