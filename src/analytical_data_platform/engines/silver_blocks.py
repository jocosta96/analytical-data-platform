"""Silver DataFrame blocks. Pandas stays in this engine module."""

import json
import logging
from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal

import pandas as pd

from analytical_data_platform.engines.silver_schema import (
    ARTICLE_COLUMNS,
    COMPANY_COLUMNS,
)
from analytical_data_platform.rules.categories import display_label, normalize_category
from analytical_data_platform.rules.companies import company_id_for
from analytical_data_platform.rules.dates import publication_date_status
from analytical_data_platform.rules.enrichment import company_size, is_ai_related
from analytical_data_platform.rules.revenue import parse_revenue

logger = logging.getLogger(__name__)


def build_article_frames(
    articles: pd.DataFrame,
    mapping: Mapping[str, str],
    *,
    currency_rates: Mapping[str, Decimal],
    pipeline_id: str,
    transformed_at: datetime,
    show_frames: bool,
) -> pd.DataFrame:
    """Standardize articles. Company matching stays in the star schema."""
    articles = _ensure_columns(articles, ("author", "word_count"))
    _preview("bronze_articles", articles, show_frames)
    articles = _apply_article_blocks(articles, mapping, currency_rates, show_frames)
    return _prepare_articles(_stamp(articles, pipeline_id, transformed_at))


def build_company_frame(
    companies: pd.DataFrame,
    mapping: Mapping[str, str],
    *,
    aliases_by_name: Mapping[str, tuple[str, ...]],
    pipeline_id: str,
    transformed_at: datetime,
    show_frames: bool,
) -> pd.DataFrame:
    """Standardize the company dataset only."""
    _preview("bronze_companies", companies, show_frames)
    companies_out = _standardize_companies(
        companies,
        mapping,
        aliases_by_name,
        pipeline_id,
        transformed_at,
    )
    _preview("companies_standardized", companies_out, show_frames)
    return companies_out


def _apply_article_blocks(
    articles: pd.DataFrame,
    mapping: Mapping[str, str],
    currency_rates: Mapping[str, Decimal],
    show_frames: bool,
) -> pd.DataFrame:
    articles = _show(
        "revenue_normalization",
        _with_revenue(articles, currency_rates),
        show_frames,
    )
    articles = _show("date_normalization", _with_dates(articles), show_frames)
    articles = _show(
        "category_normalization",
        _with_categories(articles, mapping),
        show_frames,
    )
    return _show("ai_identification", _with_ai(articles), show_frames)


def _show(block: str, frame: pd.DataFrame, show_frames: bool) -> pd.DataFrame:
    _preview(block, frame, show_frames)
    return frame


def _ensure_columns(frame: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    missing = {column: None for column in columns if column not in frame.columns}
    if not missing:
        return frame
    return frame.assign(**missing)


def _with_revenue(
    frame: pd.DataFrame, currency_rates: Mapping[str, Decimal]
) -> pd.DataFrame:
    parsed = [
        parse_revenue(value, currency_rates) for value in _cells(frame["revenue"])
    ]
    return frame.assign(
        original_revenue=[item.original_value for item in parsed],
        arr_usd=pd.Series([item.normalized_value for item in parsed], dtype="Int64"),
        revenue_currency=[item.currency for item in parsed],
        conversion_rate=[item.conversion_rate for item in parsed],
        revenue_parse_status=[item.status for item in parsed],
    )


def _with_dates(frame: pd.DataFrame) -> pd.DataFrame:
    source = frame["published_date"]
    parsed = _parse_dates(source)
    status = [
        publication_date_status(value, None if pd.isna(stamp) else stamp)
        for value, stamp in zip(_cells(source), parsed.tolist(), strict=True)
    ]
    return frame.assign(
        original_published_date=source,
        published_date=parsed,
        date_parse_status=status,
    )


def _parse_dates(values: pd.Series) -> pd.Series:
    """Parse ISO dates first, then day-first mixed dates for the rest."""
    text = values.astype("string")
    parsed = pd.to_datetime(text, format="%Y-%m-%d", errors="coerce", utc=True)
    pending = parsed.isna() & text.notna() & text.str.strip().ne("")
    if bool(pending.any()):
        parsed.loc[pending] = pd.to_datetime(
            text.loc[pending],
            format="mixed",
            dayfirst=True,
            errors="coerce",
            utc=True,
        )
    return parsed


def _with_categories(frame: pd.DataFrame, mapping: Mapping[str, str]) -> pd.DataFrame:
    parsed = [normalize_category(value, mapping) for value in _cells(frame["category"])]
    return frame.assign(
        original_category=[item.original_value for item in parsed],
        category=[item.normalized for item in parsed],
        category_status=[item.status for item in parsed],
    )


def _with_ai(frame: pd.DataFrame) -> pd.DataFrame:
    flags = [is_ai_related(category, None) for category in _cells(frame["category"])]
    return frame.assign(is_ai_related=flags)


def _standardize_companies(
    frame: pd.DataFrame,
    mapping: Mapping[str, str],
    aliases_by_name: Mapping[str, tuple[str, ...]],
    pipeline_id: str,
    transformed_at: datetime,
) -> pd.DataFrame:
    parsed = [normalize_category(value, mapping) for value in _cells(frame["industry"])]
    standardized = frame.assign(
        company_id=pd.Series(
            [company_id_for(str(name)) for name in _cells(frame["company_name"])],
            index=frame.index,
            dtype="string",
        ),
        original_industry=[item.original_value for item in parsed],
        industry=[display_label(item) for item in parsed],
        industry_status=[item.status for item in parsed],
        aliases=_alias_lists(frame, aliases_by_name),
        founded_year=pd.to_numeric(frame["founded_year"], errors="coerce").astype(
            "Int64"
        ),
        employee_count=pd.to_numeric(frame["employee_count"], errors="coerce").astype(
            "Int64"
        ),
        company_size_category=[
            company_size(count) for count in _cells(frame["employee_count"])
        ],
        transform_pipeline_id=pipeline_id,
        transformed_at=transformed_at,
        execution_date=_as_dates(frame["execution_date"]),
    )
    return standardized.reindex(columns=list(COMPANY_COLUMNS))


def _prepare_articles(frame: pd.DataFrame) -> pd.DataFrame:
    prepared = frame.assign(
        published_date=_as_dates(frame["published_date"]),
        execution_date=_as_dates(frame["execution_date"]),
        arr_usd=frame["arr_usd"].astype("Int64"),
        is_ai_related=frame["is_ai_related"].astype("boolean"),
        word_count=frame["word_count"].astype("string"),
    )
    return prepared.reindex(columns=list(ARTICLE_COLUMNS))


def _stamp(
    frame: pd.DataFrame, pipeline_id: str, transformed_at: datetime
) -> pd.DataFrame:
    return frame.assign(
        transform_pipeline_id=pipeline_id, transformed_at=transformed_at
    )


def _preview(block: str, frame: pd.DataFrame, show_frames: bool) -> None:
    if not show_frames:
        logger.info("silver transformation block %s rows=%s", block, len(frame))
        return
    with pd.option_context(
        "display.max_rows",
        None,
        "display.max_columns",
        None,
        "display.width",
        None,
        "display.max_colwidth",
        None,
    ):
        rendered = frame.to_string(index=False)
    logger.info(
        "silver transformation block %s rows=%s\n%s", block, len(frame), rendered
    )


def _alias_lists(
    frame: pd.DataFrame,
    aliases_by_name: Mapping[str, tuple[str, ...]],
) -> list[str | None]:
    lists: list[str | None] = []
    for name in _cells(frame["company_name"]):
        aliases = aliases_by_name.get(str(name).strip(), ())
        lists.append(None if not aliases else json.dumps(list(aliases)))
    return lists


def _cells(series: pd.Series) -> list[object]:
    values: list[object] = []
    for value in series.tolist():
        if value is pd.NA:
            values.append(None)
            continue
        try:
            missing = bool(pd.isna(value))
        except (TypeError, ValueError):
            missing = False
        values.append(None if missing else value)
    return values


def _as_dates(series: pd.Series) -> list[date | None]:
    values: list[date | None] = []
    for value in _cells(series):
        if value is None:
            values.append(None)
        elif isinstance(value, datetime):
            values.append(value.date())
        elif isinstance(value, date):
            values.append(value)
        else:
            values.append(date.fromisoformat(str(value)[:10]))
    return values
