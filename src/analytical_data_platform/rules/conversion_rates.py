"""Load USD conversion factors from bronze rate rows."""

from collections.abc import Mapping
from decimal import Decimal

_SUPPORTED = ("USD", "EUR", "GBP", "JPY")
_PAIR_SUFFIX = "_USD"


def currency_rates_from_rows(
    rows: Mapping[str, tuple[object, object]],
) -> dict[str, Decimal]:
    """Build one USD rate per currency from ``rate_pair``, dividend, and divisor."""
    rates: dict[str, Decimal] = {}
    for rate_pair, (dividend, divisor) in rows.items():
        currency = _currency_code(rate_pair)
        if currency is None:
            continue
        rates[currency] = _usd_rate(dividend, divisor)
    missing = [code for code in _SUPPORTED if code not in rates]
    if missing:
        joined = ", ".join(missing)
        raise ValueError(f"Conversion rates are missing currencies: {joined}.")
    return rates


def _currency_code(rate_pair: str) -> str | None:
    pair = rate_pair.strip()
    if not pair.endswith(_PAIR_SUFFIX):
        return None
    currency = pair[: -len(_PAIR_SUFFIX)]
    if currency == "":
        return None
    return currency


def _usd_rate(dividend: object, divisor: object) -> Decimal:
    top = Decimal(str(dividend))
    bottom = Decimal(str(divisor))
    if bottom == 0:
        raise ValueError("Conversion rate divisor must not be zero.")
    return top / bottom
