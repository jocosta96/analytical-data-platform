"""Parse one revenue value into USD.

The engine calls this function. It does not depend on Pandas.
"""

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

MISSING = "MISSING"
UNDISCLOSED = "UNDISCLOSED"
VALID = "VALID"
INVALID_FORMAT = "INVALID_FORMAT"
UNSUPPORTED_CURRENCY = "UNSUPPORTED_CURRENCY"

_RATE_QUANTUM = Decimal("0.0000000001")
_SYMBOLS = {"$": "USD", "€": "EUR", "£": "GBP", "¥": "JPY"}
_MAGNITUDES = {
    "k": Decimal(1_000),
    "thousand": Decimal(1_000),
    "thousands": Decimal(1_000),
    "m": Decimal(1_000_000),
    "million": Decimal(1_000_000),
    "millions": Decimal(1_000_000),
    "b": Decimal(1_000_000_000),
    "bn": Decimal(1_000_000_000),
    "billion": Decimal(1_000_000_000),
    "billions": Decimal(1_000_000_000),
}
_UNDISCLOSED = {
    "undisclosed",
    "not disclosed",
    "non disclosed",
    "unavailable",
    "n a",
    "na",
}
_OTHER_CURRENCY = re.compile(
    r"\b(?:CAD|AUD|CHF|CNY|INR|RMB|KRW|BRL|MXN|SEK|NOK|DKK|NZD|HKD|SGD|ZAR|TRY|RUB|PLN)\b|[₹₩₽]",
    re.IGNORECASE,
)
_AMOUNT = re.compile(
    r"""
    ^\s*
    (?:(?P<symbol>[$€£¥])\s*)?
    (?:(?P<code_pre>USD|EUR|GBP|JPY)\s+)?
    (?P<number>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)
    \s*
    (?:(?P<magnitude>billions?|millions?|thousands?|bn|k|m|b))?
    \s*
    (?:(?P<code_post>USD|EUR|GBP|JPY))?
    \s*$
    """,
    re.IGNORECASE | re.VERBOSE,
)
_RANGE_SEPARATOR = re.compile(r"\s*(?:-|–|—|\bto\b)\s*", re.IGNORECASE)


@dataclass(frozen=True)
class RevenueParse:
    """Structured result for one revenue representation."""

    original_value: str | None
    normalized_value: int | None
    currency: str | None
    conversion_rate: Decimal | None
    status: str
    error: str | None


@dataclass(frozen=True)
class _Amount:
    currency: str
    rate: Decimal
    usd: Decimal
    status: str
    error: str | None


def parse_revenue(value: object, rates: Mapping[str, Decimal]) -> RevenueParse:
    """Convert one revenue representation to an integer USD amount."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return _result(None, None, MISSING, "Revenue is missing.")
    text = value if isinstance(value, str) else str(value)
    stripped = text.strip()
    if stripped == "":
        return _result(text, None, MISSING, "Revenue is missing.")
    token = re.sub(r"[\s_./-]+", " ", stripped.casefold()).strip()
    if token in _UNDISCLOSED:
        return _result(text, None, UNDISCLOSED, "Revenue is undisclosed.")

    parts = [part for part in _RANGE_SEPARATOR.split(stripped) if part.strip()]
    if len(parts) > 2:
        return _result(text, None, INVALID_FORMAT, "Revenue format is not supported.")
    if len(parts) == 2:
        return _range_result(text, parts[0], parts[1], rates)
    return _single_result(text, stripped, rates)


def _range_result(
    original: str,
    left_text: str,
    right_text: str,
    rates: Mapping[str, Decimal],
) -> RevenueParse:
    left = _parse_amount(left_text, rates)
    right = _parse_amount(right_text, rates)
    if left.status == UNSUPPORTED_CURRENCY or right.status == UNSUPPORTED_CURRENCY:
        return _result(
            original, None, UNSUPPORTED_CURRENCY, "Currency is not supported."
        )
    if (
        left.status != VALID
        or right.status != VALID
        or left.usd is None
        or right.usd is None
    ):
        return _result(
            original, None, INVALID_FORMAT, "Revenue format is not supported."
        )
    if left.currency != right.currency:
        return _result(original, None, INVALID_FORMAT, "Range currencies do not match.")
    midpoint = (left.usd + right.usd) / Decimal(2)
    amount = _Amount(left.currency, left.rate, midpoint, VALID, None)
    return _result(original, amount, VALID, None)


def _single_result(
    original: str, text: str, rates: Mapping[str, Decimal]
) -> RevenueParse:
    parsed = _parse_amount(text, rates)
    if parsed.status != VALID:
        return _result(original, None, parsed.status, parsed.error)
    return _result(original, parsed, VALID, None)


def _parse_amount(text: str, rates: Mapping[str, Decimal]) -> _Amount:
    match = _AMOUNT.fullmatch(text.strip())
    if match is None:
        if _OTHER_CURRENCY.search(text):
            return _Amount(
                "",
                Decimal(0),
                Decimal(0),
                UNSUPPORTED_CURRENCY,
                "Currency is not supported.",
            )
        return _Amount(
            "",
            Decimal(0),
            Decimal(0),
            INVALID_FORMAT,
            "Revenue format is not supported.",
        )

    symbol_currency = _SYMBOLS.get(match.group("symbol") or "")
    code = (match.group("code_pre") or match.group("code_post") or "").upper()
    if symbol_currency and code and symbol_currency != code:
        return _Amount(
            "",
            Decimal(0),
            Decimal(0),
            INVALID_FORMAT,
            "Revenue format is not supported.",
        )
    currency = symbol_currency or code or "USD"
    if currency not in rates:
        return _Amount(
            "",
            Decimal(0),
            Decimal(0),
            UNSUPPORTED_CURRENCY,
            "Currency is not supported.",
        )
    number = Decimal(match.group("number").replace(",", ""))
    magnitude = match.group("magnitude")
    multiplier = Decimal(1) if magnitude is None else _MAGNITUDES[magnitude.casefold()]
    rate = rates[currency]
    usd = number * multiplier * rate
    return _Amount(currency, rate, usd, VALID, None)


def _result(
    original: str | None,
    amount: _Amount | None,
    status: str,
    error: str | None,
) -> RevenueParse:
    if amount is None or status != VALID:
        return RevenueParse(original, None, None, None, status, error)
    normalized = int(amount.usd.quantize(Decimal(1), rounding=ROUND_HALF_UP))
    rate = amount.rate.quantize(_RATE_QUANTUM, rounding=ROUND_HALF_UP)
    return RevenueParse(original, normalized, amount.currency, rate, VALID, None)
