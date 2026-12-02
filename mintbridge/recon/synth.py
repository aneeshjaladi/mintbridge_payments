"""Generates the labelled evaluation set (30 synthetic mismatches, seeded => reproducible).

Each case has the same shape the reconciler emits plus a ground-truth `true_cause`.
Cases deliberately include hard/ambiguous ones (no memo, overlapping signals, genuinely
unexplainable) so that "human review required" has something to catch.

CAVEAT (also in the README): synthetic data written by the system's author measures wiring,
flagging behaviour and prompt quality - NOT real-world accuracy.
"""

import json
import random
import uuid
from pathlib import Path
from typing import Any

from mintbridge.recon.reconcile import (
    AMOUNT_MISMATCH,
    DUPLICATE_IN_BANK,
    MISSING_IN_BANK,
    MISSING_IN_LEDGER,
)

OUT = Path(__file__).resolve().parents[2] / "data" / "labelled_mismatches.json"


def _pid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _transpose(n: int, rng: random.Random) -> int:
    s = list(str(n))
    for _ in range(20):
        i = rng.randrange(len(s) - 1)
        if s[i] != s[i + 1]:
            s[i], s[i + 1] = s[i + 1], s[i]
            out = int("".join(s))
            if out != n and len(str(out)) == len(str(n)):
                return out
    raise RuntimeError("could not transpose")


def build_cases(seed: int = 42) -> list[dict[str, Any]]:
    rng = random.Random(seed)  # noqa: S311
    cases: list[dict[str, Any]] = []

    def add(
        cause: str, m_type: str, led: int | None, bank: int | None, ccy: str, **details: Any
    ) -> None:
        cases.append(
            {
                "id": f"case-{len(cases) + 1:02d}",
                "true_cause": cause,
                "mismatch": {
                    "type": m_type,
                    "payment_id": _pid(rng),
                    "bank_reference": "BNK-" + uuid.UUID(int=rng.getrandbits(128)).hex[:12].upper(),
                    "ledger_amount_minor": led,
                    "bank_amount_minor": bank,
                    "currency": ccy,
                    "details": details,
                },
            }
        )

    # 5x fee deducted (3 with a memo hint, 2 without: flat fee / small % only)
    for i, memo in enumerate(["WIRE CHARGE", "FEE", "FEE ADJ", "", ""]):
        led = rng.randrange(50_000, 900_000)
        fee = 2500 if i % 2 else int(led * rng.uniform(0.005, 0.025))
        add(
            "BANK_FEE_DEDUCTED",
            AMOUNT_MISMATCH,
            led,
            led - fee,
            rng.choice(["USD", "EUR", "GBP"]),
            difference_minor=-fee,
            cross_currency=False,
            bank_memo=memo,
        )

    # 4x fx rate difference (cross-currency, either direction, 2 with memo)
    for memo in ["FX ADJ", "", "RATE DIFF", ""]:
        led = rng.randrange(100_000, 800_000)
        diff = int(led * rng.choice([-1, 1]) * rng.uniform(0.002, 0.012))
        add(
            "FX_RATE_DIFFERENCE",
            AMOUNT_MISMATCH,
            led,
            led + diff,
            "USD",
            difference_minor=diff,
            cross_currency=True,
            ledger_fx_rate="0.9213",
            bank_memo=memo,
        )

    # 4x timing cut-off: missing in bank, settled 5-40 min before 17:00 UTC
    for mins in (6, 14, 25, 38):
        add(
            "TIMING_CUTOFF",
            MISSING_IN_BANK,
            rng.randrange(20_000, 700_000),
            None,
            "USD",
            payment_status="SETTLED",
            bank_cutoff_utc="17:00",
            minutes_before_cutoff=mins,
        )

    # 4x duplicate rows
    for _ in range(4):
        led = rng.randrange(20_000, 700_000)
        add(
            "BANK_DUPLICATE_ROW",
            DUPLICATE_IN_BANK,
            led,
            led,
            rng.choice(["USD", "EUR"]),
            row_count=2,
            rows_identical=True,
            bank_memo="",
        )

    # 4x bank has a payment we never recorded
    for memo in ["", "REMIT", "", "INCOMING"]:
        add(
            "NOT_RECORDED_IN_LEDGER",
            MISSING_IN_LEDGER,
            None,
            rng.randrange(10_000, 900_000),
            "USD",
            bank_memo=memo,
            bank_settled_at="2026-11-30T10:12:00+00:00",
        )

    # 3x transposed digits
    for _ in range(3):
        led = rng.randrange(10_000, 900_000)
        bank = _transpose(led, rng)
        add(
            "AMOUNT_TYPO",
            AMOUNT_MISMATCH,
            led,
            bank,
            "USD",
            difference_minor=bank - led,
            cross_currency=False,
            bank_memo="",
        )

    # 3x partial settlement (2 with memo)
    for frac, memo in [(0.5, "PARTIAL"), (0.25, "PART PMT"), (0.75, "")]:
        led = rng.randrange(40_000, 800_000) // 4 * 4
        bank = int(led * frac)
        add(
            "PARTIAL_SETTLEMENT",
            AMOUNT_MISMATCH,
            led,
            bank,
            "EUR",
            difference_minor=bank - led,
            cross_currency=False,
            bank_memo=memo,
        )

    # 3x genuinely unexplainable -> correct behaviour is UNKNOWN + human review
    add(
        "UNKNOWN",
        MISSING_IN_BANK,
        310_000,
        None,
        "USD",
        payment_status="SETTLED",
        bank_cutoff_utc="17:00",
        minutes_before_cutoff=720,
    )
    add(
        "UNKNOWN",
        AMOUNT_MISMATCH,
        123_456,
        187_001,
        "USD",
        difference_minor=63_545,
        cross_currency=False,
        bank_memo="",
    )
    add(
        "UNKNOWN",
        AMOUNT_MISMATCH,
        88_000,
        91_337,
        "GBP",
        difference_minor=3_337,
        cross_currency=False,
        bank_memo="ADJ",
    )

    rng.shuffle(cases)
    for i, c in enumerate(cases, start=1):
        c["id"] = f"case-{i:02d}"
    return cases


def main() -> None:
    cases = build_cases()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(cases, indent=2))
    print(f"wrote {len(cases)} cases to {OUT}")


if __name__ == "__main__":
    main()
