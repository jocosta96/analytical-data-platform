"""Status for one publication date after the engine has parsed it.

The engine tries ISO ``YYYY-MM-DD`` first, then ``pandas`` mixed parsing with
``dayfirst=True``. A blank value is missing. A value that does not parse is
invalid. Year, quarter, and month are derived for the article dimension.
"""

import math
from datetime import date, datetime

MISSING = "MISSING"
VALID = "VALID"
INVALID = "INVALID"


def publication_date_status(value: object, parsed: object) -> str:
    """Classify one source value once a parse result is known."""
    if _blank(value):
        return MISSING
    if parsed is None:
        return INVALID
    return VALID


def coerce_date(value: object) -> date | None:
    """Return a calendar date, or null when the value is missing or invalid."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text == "":
            return None
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    isoformat = getattr(value, "isoformat", None)
    if not callable(isoformat):
        return None
    try:
        return date.fromisoformat(str(isoformat())[:10])
    except ValueError:
        return None


def publication_parts(value: object) -> tuple[int | None, int | None, int | None]:
    """Return year, calendar quarter, and month for one publication date."""
    published = coerce_date(value)
    if published is None:
        return None, None, None
    quarter = (published.month - 1) // 3 + 1
    return published.year, quarter, published.month


def _blank(value: object) -> bool:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return True
    return str(value).strip() == ""
