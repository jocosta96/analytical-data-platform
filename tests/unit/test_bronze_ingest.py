import json
from datetime import UTC, datetime
from pathlib import Path

from analytical_data_platform.contracts.ingest import (
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.jobs import bronze_articles, bronze_companies
from analytical_data_platform.jobs.bronze_articles import (
    main as articles_main,
)
from analytical_data_platform.jobs.bronze_articles import (
    run_bronze_articles_ingest,
)
from analytical_data_platform.jobs.bronze_companies import run_bronze_companies_ingest
from analytical_data_platform.jobs.partitions import (
    bronze_run_paths,
    logical_date_from_ds,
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
    assert paths.articles_bronze == (
        tmp_path / "10_bronze/articles/2026/12/05/articles.parquet"
    )
    assert paths.companies_bronze == (
        tmp_path / "10_bronze/companies/2026/12/05/companies.parquet"
    )
    assert paths.conversion_rates_source == (
        tmp_path
        / "00_raw/flat_files/currency_conversion_dates/2026/12/05/conversion_rates.json"
    )
    assert paths.conversion_rates_bronze == (
        tmp_path / "10_bronze/conversion_rates/2026/12/05/conversion_rates.parquet"
    )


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
        == tmp_path / "10_bronze/articles/2026/12/05/articles.parquet"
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


def test_local_articles_main_does_not_call_companies(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    called: dict[str, object] = {}

    def articles(**kwargs: object) -> dict[str, object]:
        called["articles"] = kwargs
        return {"dataset": "articles", "record_count": 2}

    def companies(**kwargs: object) -> dict[str, object]:
        called["companies"] = kwargs
        return {"dataset": "companies"}

    monkeypatch.setattr(bronze_articles, "run_bronze_articles_ingest", articles)
    monkeypatch.setattr(bronze_companies, "run_bronze_companies_ingest", companies)

    code = articles_main(["--date", "2026-12-05", "--data-root", str(tmp_path)])

    assert code == 0
    assert "companies" not in called
    assert not hasattr(bronze_articles, "run_bronze_companies_ingest")
    assert called["articles"]["pipeline_id"] == "local"
    assert called["articles"]["data_root"] == tmp_path
    printed = json.loads(capsys.readouterr().out)
    assert printed["dataset"] == "articles"
    assert printed["record_count"] == 2


def test_local_articles_main_defaults_to_today_utc(tmp_path: Path, monkeypatch) -> None:
    today = datetime(2026, 12, 6, tzinfo=UTC)
    called: dict[str, object] = {}

    def articles(**kwargs: object) -> dict[str, object]:
        called.update(kwargs)
        return {"dataset": "articles"}

    monkeypatch.setattr(bronze_articles, "run_bronze_articles_ingest", articles)
    monkeypatch.setattr(
        "analytical_data_platform.jobs.local_run.utc_today", lambda: today
    )

    articles_main(["--data-root", str(tmp_path)])

    assert called["logical_date"] == today
