"""Gold warehouse contracts, one dataset per job.

Each engine reads its inputs, writes that dataset, and returns stats.
Callers do not receive rows or DataFrames.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path


@dataclass(frozen=True)
class CompanyGoldRequest:
    """Silver companies and the company-dimension outputs."""

    silver_database_path: Path
    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date


@dataclass(frozen=True)
class CompanyGoldStats:
    """Outcome of the company dimension load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    table_checksum: str
    silver_checksum: str
    loaded_at: datetime
    company_count: int


@dataclass(frozen=True)
class ArticleGoldRequest:
    """Silver articles, silver companies, and the article-dimension outputs."""

    silver_database_path: Path
    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    dead_letter_path: Path
    unresolved_export_path: Path
    accept_threshold: int = 95
    review_threshold: int = 85


@dataclass(frozen=True)
class ArticleGoldStats:
    """Outcome of the article dimension load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    table_checksum: str
    silver_checksum: str
    loaded_at: datetime
    article_count: int
    matched_count: int
    ambiguous_count: int
    unmatched_count: int
    valid_arr_count: int
    invalid_or_missing_arr_count: int
    dead_letter_path: Path
    dead_letter_checksum: str
    dead_letter_count: int
    unresolved_export_path: Path


@dataclass(frozen=True)
class ArrGoldRequest:
    """Article dimension and the ARR fact, views, and CSV exports."""

    warehouse_path: Path
    fact_export_path: Path
    latest_export_path: Path
    quarterly_export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    dead_letter_path: Path
    full_refresh: bool = False


@dataclass(frozen=True)
class ArrGoldStats:
    """Outcome of the ARR observation load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    fact_export_path: Path
    latest_export_path: Path
    quarterly_export_path: Path
    table_checksum: str
    article_checksum: str
    loaded_at: datetime
    observation_count: int
    companies_with_observations: int
    latest_count: int
    quarterly_count: int
    dead_letter_path: Path
    dead_letter_checksum: str
    dead_letter_count: int


@dataclass(frozen=True)
class EmbeddingGoldRequest:
    """Silver articles and the embedding table."""

    silver_database_path: Path
    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    dead_letter_path: Path


@dataclass(frozen=True)
class EmbeddingGoldStats:
    """Outcome of the embedding load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    table_checksum: str
    silver_checksum: str
    loaded_at: datetime
    model_name: str
    model_version: str
    generated_count: int
    reused_count: int
    invalid_count: int
    dead_letter_path: Path
    dead_letter_checksum: str
    dead_letter_count: int


@dataclass(frozen=True)
class SimilarGoldRequest:
    """Stored embeddings and the top-similar-articles table."""

    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date
    top_k: int = 3


@dataclass(frozen=True)
class SimilarGoldStats:
    """Outcome of the similar-articles load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    table_checksum: str
    loaded_at: datetime
    recommendation_count: int
    source_count: int


@dataclass(frozen=True)
class AiArticleExportRequest:
    """Warehouse tables and the AI article CSV."""

    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date


@dataclass(frozen=True)
class AiArticleExportStats:
    """Outcome of the AI article export. The CSV is the only output."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    export_checksum: str
    loaded_at: datetime
    row_count: int
    excluded_by_arr_count: int


@dataclass(frozen=True)
class DateGoldRequest:
    """Silver articles and the date-dimension outputs."""

    silver_database_path: Path
    warehouse_path: Path
    export_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date


@dataclass(frozen=True)
class DateGoldStats:
    """Outcome of the date dimension load."""

    batch_id: str
    pipeline_id: str
    execution_date: date
    warehouse_path: Path
    export_path: Path
    table_checksum: str
    silver_checksum: str
    loaded_at: datetime
    date_count: int


class CompanyGoldLoad(ABC):
    """Read silver companies and write the company dimension."""

    @abstractmethod
    def load(self, request: CompanyGoldRequest) -> CompanyGoldStats:
        """Write the company dimension and its CSV."""


class DateGoldLoad(ABC):
    """Read silver publication dates and write the date dimension."""

    @abstractmethod
    def load(self, request: DateGoldRequest) -> DateGoldStats:
        """Write the date dimension and its CSV."""


class ArticleGoldLoad(ABC):
    """Read silver articles and companies and write the article dimension."""

    @abstractmethod
    def load(self, request: ArticleGoldRequest) -> ArticleGoldStats:
        """Write the article dimension and its CSV."""


class ArrGoldLoad(ABC):
    """Read the article dimension and write ARR observations."""

    @abstractmethod
    def load(self, request: ArrGoldRequest) -> ArrGoldStats:
        """Write the fact table, the two views, and their CSVs."""


class EmbeddingGoldLoad(ABC):
    """Read silver articles and write article embeddings."""

    @abstractmethod
    def load(self, request: EmbeddingGoldRequest) -> EmbeddingGoldStats:
        """Write embeddings and their CSV."""


class SimilarGoldLoad(ABC):
    """Read stored embeddings and write top-similar recommendations."""

    @abstractmethod
    def load(self, request: SimilarGoldRequest) -> SimilarGoldStats:
        """Write ``top_similar_articles`` and its CSV."""


class AiArticleExport(ABC):
    """Read modeled tables and write the AI article CSV."""

    @abstractmethod
    def export(self, request: AiArticleExportRequest) -> AiArticleExportStats:
        """Write ``ai_articles_enriched.csv``."""
