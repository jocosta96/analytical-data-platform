from datetime import date
from decimal import Decimal

import pytest

from analytical_data_platform.rules.categories import normalize_category
from analytical_data_platform.rules.companies import (
    CompanyRecord,
    company_id_for,
    match_company,
)
from analytical_data_platform.rules.dates import publication_date_status
from analytical_data_platform.rules.enrichment import (
    COMPANY_SIZE_BANDS,
    company_age,
    company_size,
    is_ai_related,
)
from analytical_data_platform.rules.revenue import parse_revenue

STANDARD_USD_RATES = {
    "USD": Decimal("1.00"),
    "EUR": Decimal("1.10"),
    "GBP": Decimal("1.27"),
    "JPY": Decimal(1) / Decimal(150),
}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("$5.2B", 5_200_000_000),
        ("$5,200,000,000", 5_200_000_000),
        ("5.2 billion", 5_200_000_000),
        ("500M USD", 500_000_000),
        ("€2.1B", 2_310_000_000),
        ("£1B", 1_270_000_000),
        ("¥150B", 1_000_000_000),
        ("$10M-$20M", 15_000_000),
    ],
)
def test_parse_revenue_acceptance_values(raw: str, expected: int) -> None:
    parsed = parse_revenue(raw, STANDARD_USD_RATES)

    assert parsed.status == "VALID"
    assert parsed.normalized_value == expected
    assert parsed.original_value == raw
    assert parsed.normalized_value != 0 or expected == 0


def test_parse_revenue_missing_undisclosed_and_invalid_are_not_zero() -> None:
    missing = parse_revenue("", STANDARD_USD_RATES)
    undisclosed = parse_revenue("N/A", STANDARD_USD_RATES)
    invalid = parse_revenue("not a revenue", STANDARD_USD_RATES)
    unsupported = parse_revenue("10M CAD", STANDARD_USD_RATES)

    assert missing.status == "MISSING"
    assert undisclosed.status == "UNDISCLOSED"
    assert invalid.status == "INVALID_FORMAT"
    assert unsupported.status == "UNSUPPORTED_CURRENCY"
    assert missing.normalized_value is None
    assert undisclosed.normalized_value is None
    assert invalid.normalized_value is None
    assert unsupported.normalized_value is None


def test_parse_revenue_keeps_eur_rate() -> None:
    parsed = parse_revenue("€2.1B", STANDARD_USD_RATES)

    assert parsed.currency == "EUR"
    assert parsed.conversion_rate == Decimal("1.10")


def test_publication_date_status_uses_the_parse_result() -> None:
    assert publication_date_status("", None) == "MISSING"
    assert publication_date_status(None, None) == "MISSING"
    assert publication_date_status("2024-02-31", None) == "INVALID"
    assert publication_date_status("2024-03-15", date(2024, 3, 15)) == "VALID"


def test_category_mapping_and_unknown_labels() -> None:
    assert (
        normalize_category("Artificial Intelligence / Machine Learning").normalized
        == "AI_ML"
    )
    assert normalize_category("AI / ML").normalized == "AI_ML"
    assert normalize_category("Fintech").normalized == "FINTECH"
    assert normalize_category("Cybersecurity").normalized == "CYBERSECURITY"
    unknown = normalize_category("Space Mining")
    assert unknown.status == "UNMAPPED"
    assert unknown.normalized is None
    assert unknown.original_value == "Space Mining"


def test_company_exact_and_alias_matches() -> None:
    companies = (
        CompanyRecord("OpenAI", ("Open AI",)),
        CompanyRecord("Wide Corp", ()),
    )

    exact = match_company("openai", companies)
    alias = match_company("Open AI", companies)

    assert exact.status == "MATCHED"
    assert exact.method == "EXACT"
    assert exact.company_id == company_id_for("OpenAI")
    assert alias.status == "MATCHED"
    assert alias.method == "ALIAS"
    assert alias.company_id == exact.company_id


def test_company_review_band_stays_unassigned() -> None:
    companies = (CompanyRecord("Acme Corporation"), CompanyRecord("Other Co"))

    ambiguous = match_company(
        "Acme Corp",
        companies,
        accept_threshold=100,
        review_threshold=0,
    )
    unmatched = match_company(
        "QQQQ",
        companies,
        accept_threshold=100,
        review_threshold=100,
    )

    assert ambiguous.status == "AMBIGUOUS"
    assert ambiguous.company_id is None
    assert ambiguous.candidate_name == "Acme Corporation"
    assert unmatched.status == "UNMATCHED"
    assert unmatched.company_id is None


def test_tied_fuzzy_candidates_stay_ambiguous() -> None:
    result = match_company(
        "Alpha",
        (CompanyRecord("Alpha One"), CompanyRecord("Alpha Two")),
        accept_threshold=0,
        review_threshold=0,
    )

    assert result.status == "AMBIGUOUS"
    assert result.company_id is None


def test_company_size_bands_cover_the_requirement_ranges() -> None:
    small, medium, large = COMPANY_SIZE_BANDS
    assert small.company_size_category == "Small"
    assert small.min_employees == 0
    assert small.max_employees == 9_999
    assert medium.min_employees == 10_000
    assert medium.max_employees == 30_000
    assert large.min_employees == 30_001
    assert large.max_employees == 999_999_999  # closed-interval sentinel, not a cap


def test_company_age_and_size() -> None:
    assert company_age(2024, 2015) == 9
    assert company_age(2010, 2015) is None
    assert company_age(None, 2015) is None
    assert company_size(None) is None
    assert company_size(9_999) == "Small"
    assert company_size(10_000) == "Medium"
    assert company_size(30_000) == "Medium"
    assert company_size(30_001) == "Large"
    assert company_size(999_999_999) == "Large"
    assert company_size(1_000_000_000) is None


def test_ai_related_needs_only_one_condition() -> None:
    assert is_ai_related("AI_ML", "FINTECH") is True
    assert is_ai_related("FINTECH", "AI_ML") is True
    assert is_ai_related("FINTECH", "FINTECH") is False
    assert is_ai_related(None, None) is False
