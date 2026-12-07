"""ARR observation identity and the valid-observation rule."""

import hashlib
import math
import numbers
from decimal import Decimal

from analytical_data_platform.rules.revenue import MISSING, VALID

MISSING_ARR = "MISSING_ARR"
INVALID_ARR = "INVALID_ARR"

ARR_MINIMUM_EXCLUSIVE = 50_000_000


def observation_id_for(article_id: str) -> str:
    """Deterministic observation id for one article."""
    if article_id.strip() == "":
        raise ValueError("article_id is required for an ARR observation.")
    return hashlib.sha256(article_id.encode("utf-8")).hexdigest()


def coerce_arr(value: object) -> int | None:
    """Return an integer ARR, or null when the value is missing or fractional."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, float):
        if math.isnan(value) or not value.is_integer():
            return None
        return int(value)
    if isinstance(value, Decimal):
        if value != value.to_integral_value():
            return None
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        if text == "":
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return None


def is_valid_arr(status: object, arr_usd: object) -> bool:
    """True when the parse succeeded and the USD amount is present."""
    return status == VALID and coerce_arr(arr_usd) is not None


def arr_rejection_reason(status: object) -> str:
    """Dead-letter reason for an article that does not produce an observation."""
    if status == MISSING:
        return MISSING_ARR
    return INVALID_ARR
