"""Currency metadata and FX conversion. Decimal only; results are rounded DOWN to a minor unit
(the platform never gives away a fraction of a minor unit)."""

from decimal import ROUND_DOWN, Decimal

# ISO-4217 minor-unit exponents (JPY has none).
EXPONENT = {"USD": 2, "EUR": 2, "GBP": 2, "INR": 2, "CAD": 2, "AUD": 2, "JPY": 0}
SUPPORTED = tuple(EXPONENT)

# Mock mid-market rates: 1 USD in each currency.
BASE_USD_RATES = {
    "USD": Decimal("1"),
    "EUR": Decimal("0.92"),
    "GBP": Decimal("0.79"),
    "INR": Decimal("83.20"),
    "CAD": Decimal("1.36"),
    "AUD": Decimal("1.52"),
    "JPY": Decimal("151.00"),
}


def convert_minor(amount_minor: int, rate: Decimal, from_ccy: str, to_ccy: str) -> int:
    major = Decimal(amount_minor) / (Decimal(10) ** EXPONENT[from_ccy])
    target_major = major * rate
    return int((target_major * (Decimal(10) ** EXPONENT[to_ccy])).to_integral_value(ROUND_DOWN))
