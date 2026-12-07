"""Silver transform contracts, one dataset per job.

Each engine reads bronze Parquet, upserts that dataset into its DuckDB file,
and returns stats. Callers do not receive rows or DataFrames.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path


@dataclass(frozen=True)
class ArticleSilverRequest:
    """Bronze articles and the shared silver database."""

    articles_bronze_path: Path
    conversion_rates_bronze_path: Path
    database_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    show_frames: bool = False


@dataclass(frozen=True)
class ArticleSilverStats:
    """Outcome of the article silver transform. Paths and counts, not rows."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    show_frames: bool
    database_path: Path
    articles_checksum: str
    articles_bronze_checksum: str
    conversion_rates_bronze_checksum: str
    transformed_at: datetime
    article_count: int
    valid_revenue_count: int
    missing_revenue_count: int
    undisclosed_revenue_count: int
    invalid_revenue_count: int
    unsupported_currency_count: int
    valid_date_count: int
    missing_date_count: int
    invalid_date_count: int
    unmapped_category_count: int
    ai_related_count: int


@dataclass(frozen=True)
class CompanySilverRequest:
    """Bronze companies, the curated alias file, and the company database."""

    companies_bronze_path: Path
    aliases_path: Path
    database_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    show_frames: bool = False


@dataclass(frozen=True)
class CompanySilverStats:
    """Outcome of the company silver transform. Paths and counts, not rows."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    show_frames: bool
    database_path: Path
    companies_checksum: str
    companies_bronze_checksum: str
    transformed_at: datetime
    company_count: int
    unmapped_industry_count: int


class ArticleSilverTransform(ABC):
    """Read bronze articles and write the silver article dataset."""

    @abstractmethod
    def transform(self, request: ArticleSilverRequest) -> ArticleSilverStats:
        """Write silver articles and return paths, counts, and checksums."""


class CompanySilverTransform(ABC):
    """Read bronze companies and write the silver company dataset."""

    @abstractmethod
    def transform(self, request: CompanySilverRequest) -> CompanySilverStats:
        """Write silver companies and return paths, counts, and a checksum."""
