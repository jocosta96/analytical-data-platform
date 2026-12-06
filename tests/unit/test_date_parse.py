from datetime import date

import pandas as pd

from analytical_data_platform.engines.silver_blocks import _parse_dates


def test_iso_dates_are_parsed_before_day_first_fallback() -> None:
    parsed = _parse_dates(
        pd.Series(["2026-12-06", "06/12/2026", "Dec 6, 2026", "2026.12.06"])
    )

    assert parsed.dt.date.tolist() == [
        date(2026, 12, 6),
        date(2026, 12, 6),
        date(2026, 12, 6),
        date(2026, 6, 12),
    ]


def test_impossible_day_first_dates_fall_through_and_invalid_dates_stay_empty() -> None:
    parsed = _parse_dates(pd.Series(["03/15/2024", "2024-02-31", ""]))

    assert parsed.dt.date.iloc[0] == date(2024, 3, 15)
    assert pd.isna(parsed.iloc[1])
    assert pd.isna(parsed.iloc[2])
