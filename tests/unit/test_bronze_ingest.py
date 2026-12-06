from datetime import UTC, datetime
from pathlib import Path

from analytical_data_platform.contracts.ingest import (
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.jobs.bronze_ingest import (
    bronze_run_paths,
    logical_date_from_ds,
    run_bronze_articles_ingest,
    run_bronze_companies_ingest,
)


def test_logical_date_from_ds_parses_airflow_ds() -> None:
    expected = datetime(2026, 12, 5, tzinfo=UTC)

    assert logical_date_from_ds("2026-12-05") == expected


def test_bronze_run_paths_follow_the_execution_date(tmp_path: Path) -> None:
    paths = bronze_run_paths(tmp_path, datetime(2026, 12, 5, tzinfo=UTC).date())

    assert paths.articles_source == (
        tmp_path / "00_raw/flat_files/tech_news/2026/12/05/tech_news.csv"
    )
    assert paths.companies_source == (
        tmp_path / "00_raw/flat_files/company_metadata/2026/12/05/company_metadata.json"
    )
    assert paths.bronze_dir == tmp_path / "10_bronze/2026/12/05"


class _RecordingIngest(BronzeIngest):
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
            source_modified_at=datetime(2026, 12, 5, 1, 2, tzinfo=UTC),
            ingested_at=datetime(2026, 12, 5, 3, 4, tzinfo=UTC),
            bronze_path=request.bronze_path,
            rejects_path=None,
            record_count=3,
            reject_count=0,
        )


def test_run_bronze_articles_ingest_uses_logical_date_and_pipeline_id(
    tmp_path: Path,
) -> None:
    engine = _RecordingIngest()

    payload = run_bronze_articles_ingest(
        logical_date=datetime(2026, 12, 5, 0, 0, tzinfo=UTC),
        pipeline_id="manual__2026-12-05T00:00:00+00:00",
        data_root=tmp_path,
        ingest=engine,
    )

    assert payload["pipeline_id"] == "manual__2026-12-05T00:00:00+00:00"
    assert payload["execution_date"] == "2026-12-05"
    assert payload["dataset"] == "articles"
    assert payload["record_count"] == 3
    assert "records" not in payload
    assert len(engine.requests) == 1
    assert (
        engine.requests[0].bronze_path
        == tmp_path / "10_bronze/2026/12/05/articles.parquet"
    )
    assert engine.requests[0].pipeline_id == "manual__2026-12-05T00:00:00+00:00"


def test_run_bronze_companies_ingest_reads_company_source(tmp_path: Path) -> None:
    engine = _RecordingIngest()

    run_bronze_companies_ingest(
        logical_date=datetime(2026, 12, 5, 0, 0, tzinfo=UTC),
        pipeline_id="manual__2026-12-05T00:00:00+00:00",
        data_root=tmp_path,
        ingest=engine,
    )

    assert len(engine.requests) == 1
    assert engine.requests[0].source == (
        tmp_path / "00_raw/flat_files/company_metadata/2026/12/05/company_metadata.json"
    )
