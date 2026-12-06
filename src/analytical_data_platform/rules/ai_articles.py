"""Eligibility for the AI article CSV."""

from datetime import date

from analytical_data_platform.rules.arr import (
    ARR_MINIMUM_EXCLUSIVE,
    coerce_arr,
    is_valid_arr,
)
from analytical_data_platform.rules.dates import coerce_date
from analytical_data_platform.rules.enrichment import is_ai_related

PUBLISHED_FROM = date(2022, 1, 1)
PUBLISHED_BEFORE = date(2025, 1, 1)


def ai_article_eligible(
    category: object,
    industry: object,
    published_date: object,
    arr_usd: object,
    revenue_parse_status: object,
) -> bool:
    """True when the article belongs in ``ai_articles_enriched.csv``.

    Category or industry must be AI_ML. The publication date must fall in
    2022, 2023, or 2024. ARR must be valid and strictly greater than
    50 million USD.
    """
    if not _ai_in_window(category, industry, published_date):
        return False
    amount = coerce_arr(arr_usd)
    if not is_valid_arr(revenue_parse_status, arr_usd) or amount is None:
        return False
    return amount > ARR_MINIMUM_EXCLUSIVE


def ai_article_excluded_for_arr(
    category: object,
    industry: object,
    published_date: object,
    arr_usd: object,
    revenue_parse_status: object,
) -> bool:
    """True when an in-window AI article has a valid ARR that is too small."""
    if not _ai_in_window(category, industry, published_date):
        return False
    amount = coerce_arr(arr_usd)
    if not is_valid_arr(revenue_parse_status, arr_usd) or amount is None:
        return False
    return amount <= ARR_MINIMUM_EXCLUSIVE


def _ai_in_window(category: object, industry: object, published_date: object) -> bool:
    if not is_ai_related(category, industry):
        return False
    published = coerce_date(published_date)
    if published is None:
        return False
    return PUBLISHED_FROM <= published < PUBLISHED_BEFORE
