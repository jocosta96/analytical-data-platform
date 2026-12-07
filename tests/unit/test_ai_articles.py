from datetime import date

from analytical_data_platform.rules.ai_articles import (
    ai_article_eligible,
    ai_article_excluded_for_arr,
)


def test_ai_article_eligible_accepts_category_or_industry_inside_the_window() -> None:
    published = date(2023, 6, 1)
    assert ai_article_eligible("AI_ML", "FINTECH", published, 50_000_001, "VALID")
    assert ai_article_eligible("FINTECH", "AI_ML", published, 50_000_001, "VALID")
    assert ai_article_eligible("AI_ML", None, date(2022, 1, 1), 60_000_000, "VALID")
    assert ai_article_eligible("AI_ML", None, date(2024, 12, 31), 60_000_000, "VALID")


def test_ai_article_eligible_rejects_the_boundary_and_non_ai_rows() -> None:
    assert not ai_article_eligible(
        "AI_ML", "AI_ML", date(2023, 1, 1), 50_000_000, "VALID"
    )
    assert not ai_article_eligible(
        "AI_ML", None, date(2021, 12, 31), 80_000_000, "VALID"
    )
    assert not ai_article_eligible("AI_ML", None, date(2025, 1, 1), 80_000_000, "VALID")
    assert not ai_article_eligible(
        "FINTECH", "CLOUD", date(2023, 1, 1), 80_000_000, "VALID"
    )
    assert not ai_article_eligible("AI_ML", None, date(2023, 1, 1), None, "MISSING")
    assert not ai_article_eligible("AI_ML", None, None, 80_000_000, "VALID")


def test_exact_fifty_million_is_counted_as_excluded_by_arr() -> None:
    assert ai_article_excluded_for_arr(
        "AI_ML", "FINTECH", date(2023, 1, 1), 50_000_000, "VALID"
    )
    assert not ai_article_excluded_for_arr(
        "AI_ML", "FINTECH", date(2023, 1, 1), 50_000_001, "VALID"
    )
    assert not ai_article_excluded_for_arr(
        "FINTECH", "CLOUD", date(2023, 1, 1), 10_000_000, "VALID"
    )
