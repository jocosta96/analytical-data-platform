"""Pandas engines that write one silver dataset and return transform stats."""

import csv
import hashlib
import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd

from analytical_data_platform.contracts.silver import (
    ArticleSilverRequest,
    ArticleSilverStats,
    ArticleSilverTransform,
    CompanySilverRequest,
    CompanySilverStats,
    CompanySilverTransform,
)
from analytical_data_platform.engines.duckdb_silver import (
    write_articles,
    write_companies,
)
from analytical_data_platform.engines.silver_blocks import (
    build_article_frames,
    build_company_frame,
)
from analytical_data_platform.engines.silver_schema import (
    ARTICLE_FIELDS,
    ARTICLE_REQUIRED,
    COMPANY_FIELDS,
    COMPANY_REQUIRED,
)
from analytical_data_platform.errors import SilverInputError
from analytical_data_platform.rules.categories import DEFAULT_CATEGORY_MAPPING
from analytical_data_platform.rules.companies import group_company_aliases
from analytical_data_platform.rules.conversion_rates import currency_rates_from_rows

logger = logging.getLogger(__name__)


class PandasArticleSilver(ArticleSilverTransform):
    """Standardize bronze articles without joining companies."""

    def __init__(
        self,
        clock: Callable[[], datetime] | None = None,
        category_mapping: Mapping[str, str] | None = None,
    ) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        self._categories = _mapping(category_mapping)

    def transform(self, request: ArticleSilverRequest) -> ArticleSilverStats:
        transformed_at = self._clock()
        currency_rates = _load_currency_rates(request.conversion_rates_bronze_path)
        articles = build_article_frames(
            _read_bronze(request.articles_bronze_path, ARTICLE_REQUIRED),
            self._categories,
            currency_rates=currency_rates,
            pipeline_id=request.pipeline_id,
            transformed_at=transformed_at,
            show_frames=request.show_frames,
        )
        articles, checksum = write_articles(
            request.database_path,
            articles,
            ARTICLE_FIELDS,
            request.execution_date,
        )
        stats = _article_stats(request, articles, checksum, transformed_at)
        _log_done(
            stats.pipeline_id, stats.batch_id, stats.article_count, stats.show_frames
        )
        return stats


class PandasCompanySilver(CompanySilverTransform):
    """Standardize bronze companies and write only the company dataset."""

    def __init__(
        self,
        clock: Callable[[], datetime] | None = None,
        category_mapping: Mapping[str, str] | None = None,
    ) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        self._categories = _mapping(category_mapping)

    def transform(self, request: CompanySilverRequest) -> CompanySilverStats:
        transformed_at = self._clock()
        bronze = _read_bronze(request.companies_bronze_path, COMPANY_REQUIRED)
        companies = build_company_frame(
            bronze,
            self._categories,
            aliases_by_name=_aliases_for(request.aliases_path, bronze),
            pipeline_id=request.pipeline_id,
            transformed_at=transformed_at,
            show_frames=request.show_frames,
        )
        stored, checksum = write_companies(
            request.database_path,
            companies,
            COMPANY_FIELDS,
            request.execution_date,
        )
        stats = _company_stats(request, stored, checksum, transformed_at)
        _log_done(
            stats.pipeline_id, stats.batch_id, stats.company_count, stats.show_frames
        )
        return stats


def _mapping(category_mapping: Mapping[str, str] | None) -> dict[str, str]:
    source = DEFAULT_CATEGORY_MAPPING if category_mapping is None else category_mapping
    return dict(source)


def _load_currency_rates(path: Path) -> dict[str, Decimal]:
    frame = _read_bronze(path, ("rate_pair", "dividend", "divisor"))
    rows = {
        str(rate_pair): (dividend, divisor)
        for rate_pair, dividend, divisor in zip(
            frame["rate_pair"],
            frame["dividend"],
            frame["divisor"],
            strict=True,
        )
    }
    try:
        return currency_rates_from_rows(rows)
    except ValueError as exc:
        raise SilverInputError(str(path), str(exc)) from exc


def _read_bronze(path: Path, required: tuple[str, ...]) -> pd.DataFrame:
    if not path.is_file():
        raise SilverInputError(str(path), "Bronze file does not exist.")
    frame = pd.read_parquet(path, engine="pyarrow").reset_index(drop=True)
    missing = [column for column in required if column not in frame.columns]
    if missing:
        joined = ", ".join(missing)
        raise SilverInputError(
            str(path), f"Bronze file is missing required columns: {joined}."
        )
    return frame


def _article_stats(
    request: ArticleSilverRequest,
    articles: pd.DataFrame,
    articles_checksum: str,
    transformed_at: datetime,
) -> ArticleSilverStats:
    return ArticleSilverStats(
        batch_id=request.batch_id,
        pipeline_id=request.pipeline_id,
        execution_date=request.execution_date,
        show_frames=request.show_frames,
        database_path=request.database_path,
        articles_checksum=articles_checksum,
        articles_bronze_checksum=_sha256(request.articles_bronze_path),
        conversion_rates_bronze_checksum=_sha256(request.conversion_rates_bronze_path),
        transformed_at=transformed_at,
        article_count=len(articles),
        valid_revenue_count=_status_count(articles, "revenue_parse_status", "VALID"),
        missing_revenue_count=_status_count(
            articles, "revenue_parse_status", "MISSING"
        ),
        undisclosed_revenue_count=_status_count(
            articles, "revenue_parse_status", "UNDISCLOSED"
        ),
        invalid_revenue_count=_status_count(
            articles, "revenue_parse_status", "INVALID_FORMAT"
        ),
        unsupported_currency_count=_status_count(
            articles, "revenue_parse_status", "UNSUPPORTED_CURRENCY"
        ),
        valid_date_count=_status_count(articles, "date_parse_status", "VALID"),
        missing_date_count=_status_count(articles, "date_parse_status", "MISSING"),
        invalid_date_count=_status_count(articles, "date_parse_status", "INVALID"),
        unmapped_category_count=_status_count(articles, "category_status", "UNMAPPED"),
        ai_related_count=_ai_count(articles),
    )


def _aliases_for(path: Path, bronze: pd.DataFrame) -> Mapping[str, tuple[str, ...]]:
    catalog = {str(name).strip() for name in bronze["company_name"].tolist()}
    try:
        grouped = group_company_aliases(_alias_rows(path), catalog)
    except (OSError, UnicodeError, ValueError, csv.Error) as exc:
        raise SilverInputError(str(path), str(exc)) from exc
    return grouped


def _alias_rows(path: Path) -> list[tuple[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not {"company_name", "alias"}.issubset(
            reader.fieldnames
        ):
            raise ValueError("Alias file must have company_name and alias columns.")
        return [
            (row.get("company_name") or "", row.get("alias") or "") for row in reader
        ]


def _company_stats(
    request: CompanySilverRequest,
    companies: pd.DataFrame,
    companies_checksum: str,
    transformed_at: datetime,
) -> CompanySilverStats:
    return CompanySilverStats(
        batch_id=request.batch_id,
        pipeline_id=request.pipeline_id,
        execution_date=request.execution_date,
        show_frames=request.show_frames,
        database_path=request.database_path,
        companies_checksum=companies_checksum,
        companies_bronze_checksum=_sha256(request.companies_bronze_path),
        transformed_at=transformed_at,
        company_count=len(companies),
        unmapped_industry_count=_status_count(companies, "industry_status", "UNMAPPED"),
    )


def _log_done(
    pipeline_id: str, batch_id: str, record_count: int, show_frames: bool
) -> None:
    logger.info(
        "silver transform completed",
        extra={
            "pipeline_id": pipeline_id,
            "batch_id": batch_id,
            "record_count": record_count,
            "show_frames": show_frames,
        },
    )


def _status_count(frame: pd.DataFrame, column: str, status: str) -> int:
    if frame.empty:
        return 0
    return int(frame[column].eq(status).sum())


def _ai_count(frame: pd.DataFrame) -> int:
    if frame.empty:
        return 0
    return int(frame["is_ai_related"].fillna(False).sum())


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
