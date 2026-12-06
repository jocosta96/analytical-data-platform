"""Ingest the article CSV and company metadata JSON into bronze Parquet."""

import logging
from datetime import date
from pathlib import Path

from analytical_data_platform.contracts.ingest import (
    BatchIngestResult,
    BronzeIngest,
    IngestRequest,
    IngestStats,
)

logger = logging.getLogger(__name__)


class IngestSources:
    """Write both source files to bronze for one pipeline run."""

    def __init__(self, ingest: BronzeIngest) -> None:
        self._ingest = ingest

    def execute(
        self,
        articles_source: Path,
        companies_source: Path,
        bronze_dir: Path,
        pipeline_id: str,
        execution_date: date,
    ) -> BatchIngestResult:
        logger.info(
            "bronze ingestion started",
            extra={
                "pipeline_id": pipeline_id,
                "execution_date": execution_date.isoformat(),
            },
        )
        articles = self.ingest_articles(
            articles_source, bronze_dir, pipeline_id, execution_date
        )
        companies = self.ingest_companies(
            companies_source, bronze_dir, pipeline_id, execution_date
        )
        logger.info(
            "bronze ingestion completed",
            extra={
                "pipeline_id": pipeline_id,
                "execution_date": execution_date.isoformat(),
                "article_count": articles.record_count,
                "company_count": companies.record_count,
                "articles_rejected": articles.reject_count,
                "companies_rejected": companies.reject_count,
            },
        )
        return BatchIngestResult(
            batch_id=pipeline_id, articles=articles, companies=companies
        )

    def ingest_articles(
        self,
        articles_source: Path,
        bronze_dir: Path,
        pipeline_id: str,
        execution_date: date,
    ) -> IngestStats:
        return self._ingest.ingest(
            _request(
                articles_source,
                "articles",
                bronze_dir / "articles.parquet",
                bronze_dir / "articles_rejects.parquet",
                pipeline_id,
                execution_date,
            )
        )

    def ingest_companies(
        self,
        companies_source: Path,
        bronze_dir: Path,
        pipeline_id: str,
        execution_date: date,
    ) -> IngestStats:
        return self._ingest.ingest(
            _request(
                companies_source,
                "companies",
                bronze_dir / "companies.parquet",
                bronze_dir / "companies_rejects.parquet",
                pipeline_id,
                execution_date,
            )
        )


def _request(
    source: Path,
    dataset_name: str,
    bronze_path: Path,
    rejects_path: Path,
    pipeline_id: str,
    execution_date: date,
) -> IngestRequest:
    return IngestRequest(
        source=source,
        dataset_name=dataset_name,
        bronze_path=bronze_path,
        rejects_path=rejects_path,
        batch_id=pipeline_id,
        pipeline_id=pipeline_id,
        execution_date=execution_date,
    )
