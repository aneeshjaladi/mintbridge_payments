"""Reconciliation job.

python -m mintbridge.recon generate-bank-file --out reports/bank.csv
python -m mintbridge.recon reconcile --bank reports/bank.csv --out reports/mismatches.json [--explain]
"""

import argparse
import asyncio
import json
from pathlib import Path

from mintbridge.config import get_settings
from mintbridge.core import make_engine, make_session_factory
from mintbridge.recon import reconcile as rc
from mintbridge.recon.ai import RuleBasedExplainer


async def _run(args: argparse.Namespace) -> None:
    settings = get_settings()
    engine = make_engine(settings)
    sf = make_session_factory(engine)
    ledger = await rc.load_ledger(sf)
    if args.cmd == "generate-bank-file":
        injected = rc.generate_bank_file(ledger, args.out)
        print(f"wrote {args.out} ({len(ledger)} ledger payments); injected anomalies:")
        print(json.dumps(injected, indent=2))
    else:
        bank_rows = rc.read_bank_file(args.bank)
        mismatches = rc.reconcile(bank_rows, ledger)
        report = rc.write_report(mismatches, args.out, len(bank_rows), len(ledger))
        if args.explain:
            explainer = RuleBasedExplainer(settings.review_confidence_threshold)
            for m in report["mismatches"]:
                m["ai"] = (await explainer.explain(m)).as_dict()
            args.out.write_text(json.dumps(report, indent=2, default=str))
        print(json.dumps({k: v for k, v in report.items() if k != "mismatches"}, indent=2))
        print(f"report written to {args.out}")
    await engine.dispose()


def main() -> None:
    p = argparse.ArgumentParser(prog="mintbridge.recon")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate-bank-file")
    g.add_argument("--out", type=Path, default=Path("reports/bank.csv"))
    r = sub.add_parser("reconcile")
    r.add_argument("--bank", type=Path, default=Path("reports/bank.csv"))
    r.add_argument("--out", type=Path, default=Path("reports/mismatches.json"))
    r.add_argument("--explain", action="store_true")
    asyncio.run(_run(p.parse_args()))


if __name__ == "__main__":
    main()
