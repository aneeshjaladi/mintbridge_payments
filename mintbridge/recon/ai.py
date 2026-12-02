"""Reconciliation assistant (rule-based, zero cost, fully offline).

Takes ONE structured mismatch and returns a structured explanation:
  explanation / likely_cause (closed enum) / suggested_action / confidence / human_review_required

Design rules:
  * It only explains; a human (or a deterministic rule) acts. It never touches money.
  * human_review_required is computed in code: low confidence or UNKNOWN cause => human review.
  * `finalize` validates any explainer's output, so a smarter explainer (e.g. an LLM) can be
    plugged in behind the `Explainer` protocol later without changing the review logic.
"""

from dataclasses import asdict, dataclass, field
from typing import Any, Protocol

CAUSES = (
    "BANK_FEE_DEDUCTED",
    "FX_RATE_DIFFERENCE",
    "TIMING_CUTOFF",
    "BANK_DUPLICATE_ROW",
    "NOT_RECORDED_IN_LEDGER",
    "AMOUNT_TYPO",
    "PARTIAL_SETTLEMENT",
    "UNKNOWN",
)

CAUSE_GUIDE = {
    "BANK_FEE_DEDUCTED": "bank amount is lower than ledger by a fee-like amount (small % or flat)",
    "FX_RATE_DIFFERENCE": "cross-currency payment; bank used a slightly different rate (either direction)",
    "TIMING_CUTOFF": "payment missing from bank file but settled shortly before the bank cut-off; "
    "expect it in the next file",
    "BANK_DUPLICATE_ROW": "identical row appears more than once in the bank file",
    "NOT_RECORDED_IN_LEDGER": "bank settled a payment id we have no record of",
    "AMOUNT_TYPO": "amounts differ only by transposed digits",
    "PARTIAL_SETTLEMENT": "bank amount is an exact fraction (e.g. 50%, 25%) of the ledger amount",
    "UNKNOWN": "evidence does not support any other cause",
}


@dataclass
class Explanation:
    explanation: str
    likely_cause: str
    suggested_action: str
    confidence: float
    human_review_required: bool
    source: str  # "rules"
    review_reasons: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class Explainer(Protocol):
    async def explain(self, mismatch: dict[str, Any]) -> Explanation: ...


def finalize(raw: dict[str, Any], threshold: float, source: str) -> Explanation:
    """Validate an explainer's output and compute the review flag."""
    reasons: list[str] = []
    cause = raw.get("likely_cause")
    if cause not in CAUSES:
        reasons.append("invalid_cause")
        cause = "UNKNOWN"
    try:
        conf = float(raw.get("confidence", 0.0))
    except (TypeError, ValueError):
        conf = 0.0
        reasons.append("invalid_confidence")
    conf = min(1.0, max(0.0, conf))
    if conf < threshold:
        reasons.append("low_confidence")
    if cause == "UNKNOWN":
        reasons.append("unknown_cause")
    if raw.get("human_review_required") is True:
        reasons.append("explainer_requested_review")
    return Explanation(
        explanation=str(raw.get("explanation", "")),
        likely_cause=cause,
        suggested_action=str(raw.get("suggested_action", "")),
        confidence=conf,
        human_review_required=bool(reasons),
        source=source,
        review_reasons=reasons,
    )


def _digits(n: int) -> list[str]:
    return sorted(str(abs(n)))


class RuleBasedExplainer:
    """Deterministic explainer: transparent, free, and easy to audit."""

    def __init__(self, threshold: float = 0.7) -> None:
        self.threshold = threshold

    async def explain(self, mismatch: dict[str, Any]) -> Explanation:
        t = mismatch["type"]
        d = mismatch.get("details", {})
        led, bank = mismatch.get("ledger_amount_minor"), mismatch.get("bank_amount_minor")
        cause, conf, why, act = "UNKNOWN", 0.3, "No rule matched.", "Investigate manually."

        if t == "DUPLICATE_IN_BANK":
            cause, conf = "BANK_DUPLICATE_ROW", 0.9 if d.get("rows_identical") else 0.6
            why = "The bank file lists this payment more than once."
            act = "Ask the bank to confirm it was paid once; ignore the duplicate row."
        elif t == "MISSING_IN_LEDGER":
            cause, conf = "NOT_RECORDED_IN_LEDGER", 0.8
            why = "The bank settled a payment id that does not exist in our ledger."
            act = "Trace the payment id with the bank; check other systems before booking."
        elif t == "MISSING_IN_BANK":
            mins = d.get("minutes_before_cutoff")
            if mins is not None and mins <= 60:
                cause, conf = "TIMING_CUTOFF", 0.85
                why = "Settled just before the bank cut-off; likely in the next file."
                act = "Re-check tomorrow's bank file."
            else:
                why = "Settled in our ledger but absent from the bank file with no timing explanation."
                act = "Raise a query with the bank."
        elif t == "AMOUNT_MISMATCH" and led and bank:
            diff, ratio = bank - led, bank / led
            if _digits(bank) == _digits(led) and bank != led:
                cause, conf, why = "AMOUNT_TYPO", 0.85, "Same digits in a different order."
                act = "Confirm the correct amount from the payment instruction."
            elif any(abs(ratio - r) < 1e-9 for r in (0.25, 0.5, 0.75)):
                cause, conf, why = "PARTIAL_SETTLEMENT", 0.85, "Bank paid an exact fraction."
                act = "Ask the bank when the remainder will be settled."
            elif d.get("cross_currency") and abs(diff) / led <= 0.02:
                cause, conf, why = "FX_RATE_DIFFERENCE", 0.75, "Small difference on an FX payment."
                act = "Compare the bank's applied rate with our locked quote."
            elif diff < 0 and abs(diff) / led <= 0.03:
                cause, conf, why = "BANK_FEE_DEDUCTED", 0.8, "Bank amount is slightly short."
                act = "Check the bank fee schedule; book the fee if confirmed."
        return finalize(
            {
                "explanation": why,
                "likely_cause": cause,
                "suggested_action": act,
                "confidence": conf,
                "human_review_required": False,
            },
            self.threshold,
            "rules",
        )
