"""Company age, size bands, and AI flags."""

import math
import numbers
from dataclasses import dataclass

SMALL = "Small"
MEDIUM = "Medium"
LARGE = "Large"


@dataclass(frozen=True)
class CompanySizeBand:
    """One employee-count range and its label."""

    company_size_category: str
    min_employees: int | None
    max_employees: int | None


COMPANY_SIZE_BANDS: tuple[CompanySizeBand, ...] = (
    CompanySizeBand(SMALL, None, 9_999),
    CompanySizeBand(MEDIUM, 10_000, 30_000),
    CompanySizeBand(LARGE, 30_001, None),
)


def company_age(publication_year: object, founded_year: object) -> int | None:
    """Return publication year minus founding year.

    The age is null when either year is missing or the article predates the
    founding year.
    """
    year = _optional_int(publication_year)
    founded = _optional_int(founded_year)
    if year is None or founded is None or year < founded:
        return None
    return year - founded


def company_size(employee_count: object) -> str | None:
    """Classify one employee count. A missing count stays null."""
    count = _optional_int(employee_count)
    if count is None or count < 0:
        return None
    for band in COMPANY_SIZE_BANDS:
        if _in_band(count, band):
            return band.company_size_category
    return None


def is_ai_related(category: object, industry: object) -> bool:
    """True when the category or the company industry is AI_ML."""
    return category == "AI_ML" or industry == "AI_ML"


def _in_band(count: int, band: CompanySizeBand) -> bool:
    if band.min_employees is not None and count < band.min_employees:
        return False
    if band.max_employees is not None and count > band.max_employees:
        return False
    return True


def _optional_int(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, float):
        if math.isnan(value) or not value.is_integer():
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