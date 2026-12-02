import csv
import json
import uuid
from pathlib import Path

from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext

from mintbridge.models import Base
from mintbridge.recon import reconcile as rc
from mintbridge.recon.ai import (
    CAUSES,
    RuleBasedExplainer,
    finalize,
)
from mintbridge.recon.eval import load_dataset, run, score
from mintbridge.worker.settlement import process_settlement
from tests.conftest import Env, make_world, post_payment
from tests.test_state_machine_and_ledger import OkGateway

# ----------------------------------------------------------------------------- reconciliation


async def test_reconciliation_finds_injected_anomalies(env: Env, tmp_path: Path) -> None:
    w = await make_world(env, funding=10_000_000)
    ids = []
    from tests.conftest import new_quote

    for _ in range(8):
        q = await new_quote(env, w.tenant, "USD", "EUR")
        pid = uuid.UUID((await post_payment(env, w, amount=20_000, quote=q)).json()["id"])
        await process_settlement(env.sf, OkGateway(), pid)
        ids.append(str(pid))

    ledger = {
        k: v for k, v in (await rc.load_ledger(env.sf)).items() if k in ids
    }  # just this test's data
    csv_path = tmp_path / "bank.csv"
    injected = rc.generate_bank_file(ledger, csv_path)
    assert {i["type"] for i in injected} == {
        rc.MISSING_IN_BANK,
        rc.AMOUNT_MISMATCH,
        rc.DUPLICATE_IN_BANK,
        rc.MISSING_IN_LEDGER,
    }

    bank_rows = rc.read_bank_file(csv_path)
    found = rc.reconcile(bank_rows, ledger)
    assert {(m.type, m.payment_id) for m in found} == {
        (i["type"], i["payment_id"]) for i in injected
    }

    report = rc.write_report(
        found, tmp_path / "out" / "mismatches.json", len(bank_rows), len(ledger)
    )
    assert report["mismatch_count"] == 4
    assert json.loads((tmp_path / "out" / "mismatches.json").read_text())["by_type"] == {
        t: 1 for t in {i["type"] for i in injected}
    }


def test_clean_file_reconciles_with_zero_mismatches(tmp_path: Path) -> None:
    from datetime import UTC, datetime

    ledger = {
        str(uuid.uuid4()): rc.LedgerRow(
            "p", 500, "USD", "SETTLED", "BNK-1", datetime.now(UTC), False, "1"
        )
        for _ in range(5)
    }
    for pid, row in ledger.items():
        row.payment_id = pid
    p = tmp_path / "b.csv"
    rc.generate_bank_file(ledger, p, inject_anomalies=False)
    with p.open() as f:
        assert len(list(csv.DictReader(f))) == 5
    assert rc.reconcile(rc.read_bank_file(p), ledger) == []


# ----------------------------------------------------------------------------- AI assistant


def test_dataset_is_30_valid_labelled_cases() -> None:
    cases = load_dataset()
    assert len(cases) == 30
    assert {c["true_cause"] for c in cases} == set(CAUSES)  # every cause is represented
    assert len({c["id"] for c in cases}) == 30


def test_finalize_flags_for_human_review_in_our_code() -> None:
    good = {
        "explanation": "e",
        "likely_cause": "BANK_FEE_DEDUCTED",
        "suggested_action": "a",
        "confidence": 0.95,
        "human_review_required": False,
    }
    assert not finalize(good, 0.7, "rules").human_review_required
    assert "low_confidence" in finalize(good | {"confidence": 0.4}, 0.7, "rules").review_reasons
    assert (
        "unknown_cause" in finalize(good | {"likely_cause": "UNKNOWN"}, 0.7, "rules").review_reasons
    )
    bad_cause = finalize(good | {"likely_cause": "ALIENS"}, 0.7, "rules")
    assert bad_cause.likely_cause == "UNKNOWN" and bad_cause.human_review_required
    assert finalize(good | {"confidence": "high"}, 0.7, "rules").human_review_required
    assert finalize(good | {"confidence": 7}, 0.7, "rules").confidence == 1.0  # clamped
    assert finalize(good | {"human_review_required": True}, 0.7, "rules").human_review_required


async def test_rule_baseline_eval_runs_and_flags_unknowns() -> None:
    cases = load_dataset()
    results = await run(RuleBasedExplainer(), cases)
    summary = score(cases, results)
    assert summary["n"] == 30
    assert summary["cause_accuracy"] >= 0.8
    unknown_ids = {c["id"] for c in cases if c["true_cause"] == "UNKNOWN"}
    flagged = {c["id"] for c, r in zip(cases, results, strict=True) if r.human_review_required}
    assert unknown_ids <= flagged  # never auto-handle the genuinely unexplainable


# ----------------------------------------------------------------------------- migrations


async def test_migrations_match_models_no_schema_drift(env: Env) -> None:
    async with env.app.state.engine.connect() as conn:
        diff = await conn.run_sync(
            lambda c: compare_metadata(MigrationContext.configure(c), Base.metadata)
        )
    assert diff == []
