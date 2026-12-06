"""Ingest job contract.

Engines read a source file, write bronze Parquet, and return stats.
Callers do not receive rows.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path


@dataclass(frozen=True)
class IngestRequest:
    """One source file and the bronze locations for a batch."""

    source: Path
    dataset_name: str
    bronze_path: Path
    rejects_path: Path
    batch_id: str
    pipeline_id: str
    execution_date: date


@dataclass(frozen=True)
class IngestStats:
    """Outcome of one bronze ingest. Contains paths and counts, not rows."""

    dataset_name: str
    batch_id: str
    pipeline_id: str
    execution_date: date
    source_path: str
    source_checksum: str
    source_modified_at: datetime
    ingested_at: datetime
    bronze_path: Path
    rejects_path: Path | None
    record_count: int
    reject_count: int


@dataclass(frozen=True)
class BatchIngestResult:
    """Bronze stats for the article and company sources of one batch."""

    batch_id: str
    articles: IngestStats
    companies: IngestStats


class BronzeIngest(ABC):
    """Read a source file and write its bronze Parquet dataset."""

    @abstractmethod
    def ingest(self, request: IngestRequest) -> IngestStats:
        """Write bronze Parquet for one source file and return ingestion stats."""
