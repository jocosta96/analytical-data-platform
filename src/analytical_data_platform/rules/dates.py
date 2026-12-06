"""Status for one publication date after the engine has parsed it.

The engine tries ISO ``YYYY-MM-DD`` first, then ``pandas`` mixed parsing with
``dayfirst=True``. A blank value is missing. A value that does not parse is
invalid. Year, quarter, and month belong on ``dim_date``.
"""

import math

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


def _blank(value: object) -> bool:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return True
    return str(value).strip() == ""
