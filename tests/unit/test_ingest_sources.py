from datetime import UTC, date, datetime
from pathlib import Path

from analytical_data_platform.contracts.ingest import (
    BatchIngestResult,
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.jobs.ingest_sources import IngestSources


class _FakeIngest(BronzeIngest):
    def __init__(self) -> None:
        self.requests: list[IngestRequest] = []

    def ingest(self, request: IngestRequest) -> IngestStats:
        self.requests.append(request)
        return IngestStats(
            dataset_name=request.dataset_name,
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            source_path=str(request.source),
            source_checksum="abc",
            source_modified_at=datetime(2026, 12, 5, tzinfo=UTC),
            ingested_at=datetime(2026, 12, 5, tzinfo=UTC),
            bronze_path=request.bronze_path,
            rejects_path=None,
            record_count=1,
            reject_count=0,
        )


def test_execute_returns_stats_for_one_batch(tmp_path: Path) -> None:
    fake = _FakeIngest()
    job = IngestSources(fake)
    articles = tmp_path / "tech_news.csv"
    companies = tmp_path / "company_metadata.json"
    bronze = tmp_path / "bronze"

    result = job.execute(
        articles,
        companies,
        bronze,
        pipeline_id="batch-001",
        execution_date=date(2026, 12, 5),
    )

    assert isinstance(result, BatchIngestResult)
    assert result.batch_id == "batch-001"
    assert result.articles.batch_id == result.companies.batch_id == "batch-001"
    assert result.articles.bronze_path == bronze / "articles.parquet"
    assert result.companies.bronze_path == bronze / "companies.parquet"
    assert result.articles.rejects_path is None
    assert not hasattr(result.articles, "records")
    assert [request.dataset_name for request in fake.requests] == [
        "articles",
        "companies",
    ]
    assert {request.batch_id for request in fake.requests} == {"batch-001"}
    assert {request.pipeline_id for request in fake.requests} == {"batch-001"}
    assert {request.execution_date for request in fake.requests} == {date(2026, 12, 5)}
