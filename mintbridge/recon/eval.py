"""Evaluation harness for the reconciliation assistant.

    python -m mintbridge.recon.eval

Reports how often the suggested cause is correct, and - more importantly for a money workflow -
how it behaves at the decision boundary: of the cases it was allowed to auto-handle (no human
review flag), how many were wrong? Those 'confidently wrong' cases are the ones that hurt.
"""

import argparse
import asyncio
import json
from collections import Counter
from pathlib import Path
from typing import Any

from mintbridge.config import get_settings
from mintbridge.recon.ai import CAUSES, Explainer, Explanation, RuleBasedExplainer

DATASET = Path(__file__).resolve().parents[2] / "data" / "labelled_mismatches.json"


def load_dataset(path: Path = DATASET) -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = json.loads(path.read_text())
    for c in cases:
        assert c["true_cause"] in CAUSES, c["id"]
    return cases


def score(cases: list[dict[str, Any]], results: list[Explanation]) -> dict[str, Any]:
    n = len(cases)
    correct = [r.likely_cause == c["true_cause"] for c, r in zip(cases, results, strict=True)]
    flagged = [r.human_review_required for r in results]
    auto = [i for i in range(n) if not flagged[i]]
    auto_wrong = [i for i in auto if not correct[i]]
    flagged_wrong = [i for i in range(n) if flagged[i] and not correct[i]]
    confusion = Counter(
        (c["true_cause"], r.likely_cause)
        for c, r, ok in zip(cases, results, correct, strict=True)
        if not ok
    )
    return {
        "n": n,
        "cause_accuracy": sum(correct) / n,
        "flagged_for_human_review": sum(flagged),
        "auto_handled": len(auto),
        "auto_handled_accuracy": (1 - len(auto_wrong) / len(auto)) if auto else None,
        "confidently_wrong": [cases[i]["id"] for i in auto_wrong],
        "wrong_but_flagged": [cases[i]["id"] for i in flagged_wrong],
        "top_confusions": [
            {"true": t, "predicted": p, "count": k} for (t, p), k in confusion.most_common(5)
        ],
    }


async def run(
    explainer: Explainer, cases: list[dict[str, Any]], concurrency: int = 5
) -> list[Explanation]:
    sem = asyncio.Semaphore(concurrency)

    async def one(c: dict[str, Any]) -> Explanation:
        async with sem:
            return await explainer.explain(c["mismatch"])

    return await asyncio.gather(*(one(c) for c in cases))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    settings = get_settings()
    explainer: Explainer = RuleBasedExplainer(settings.review_confidence_threshold)
    cases = load_dataset()
    results = asyncio.run(run(explainer, cases))
    summary = score(cases, results)
    summary["explainer"] = "rules"
    print(json.dumps(summary, indent=2))
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(
            json.dumps(
                {
                    "summary": summary,
                    "cases": [
                        {"id": c["id"], "true": c["true_cause"], **r.as_dict()}
                        for c, r in zip(cases, results, strict=True)
                    ],
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
