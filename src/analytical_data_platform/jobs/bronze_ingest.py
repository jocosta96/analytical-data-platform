"""Resolve the daily source partition and run bronze ingest."""

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from analytical_data_platform.contracts.ingest import BronzeIngest, IngestStats
from analytical_data_platform.engines.pandas_bronze import PandasBronzeIngest
from analytical_data_platform.jobs.ingest_sources import IngestSources


@dataclass(frozen=True)
class BronzeRunPaths:
    """Source files and bronze directory for one execution date."""

    articles_source: Path
    companies_source: Path
    bronze_dir: Path


def logical_date_from_ds(ds: str) -> datetime:
    """Parse Airflow ds (YYYY-MM-DD) as UTC midnight."""
    value = ds.strip()
    if value == "":
        raise ValueError("ds is required.")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"ds must be YYYY-MM-DD, got {ds!r}.") from exc
    return datetime(parsed.year, parsed.month, parsed.day, tzinfo=UTC)


def bronze_run_paths(data_root: Path, execution_date: date) -> BronzeRunPaths:
    """Map an Airflow execution date onto the raw and bronze folders."""
    day = Path(f"{execution_date:%Y}") / f"{execution_date:%m}" / f"{execution_date:%d}"
    flat_files = data_root / "00_raw" / "flat_files"
    return BronzeRunPaths(
        articles_source=flat_files / "tech_news" / day / "tech_news.csv",
        companies_source=flat_files
        / "company_metadata"
        / day
        / "company_metadata.json",
        bronze_dir=data_root / "10_bronze" / day,
    )


def run_bronze_articles_ingest(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    ingest: BronzeIngest | None = None,
) -> dict[str, object]:
    """Ingest the article CSV for an Airflow logical date."""
    execution_date = logical_date.date()
    paths = bronze_run_paths(data_root, execution_date)
    job = IngestSources(ingest or PandasBronzeIngest())
    stats = job.ingest_articles(
        paths.articles_source,
        paths.bronze_dir,
        pipeline_id=pipeline_id,
        execution_date=execution_date,
    )
    return _bronze_task_payload(pipeline_id, execution_date, stats)


def run_bronze_companies_ingest(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    ingest: BronzeIngest | None = None,
) -> dict[str, object]:
    """Ingest the company metadata JSON for an Airflow logical date."""
    execution_date = logical_date.date()
    paths = bronze_run_paths(data_root, execution_date)
    job = IngestSources(ingest or PandasBronzeIngest())
    stats = job.ingest_companies(
        paths.companies_source,
        paths.bronze_dir,
        pipeline_id=pipeline_id,
        execution_date=execution_date,
    )
    return _bronze_task_payload(pipeline_id, execution_date, stats)


def _bronze_task_payload(
    pipeline_id: str,
    execution_date: date,
    stats: IngestStats,
) -> dict[str, object]:
    payload = _stats_payload(stats)
    payload["pipeline_id"] = pipeline_id
    payload["execution_date"] = execution_date.isoformat()
    payload["dataset"] = stats.dataset_name
    return payload


def _stats_payload(stats: IngestStats) -> dict[str, object]:
    return {
        "bronze_path": str(stats.bronze_path),
        "rejects_path": None if stats.rejects_path is None else str(stats.rejects_path),
        "source_path": stats.source_path,
        "source_checksum": stats.source_checksum,
        "source_modified_at": stats.source_modified_at.isoformat(),
        "record_count": stats.record_count,
        "reject_count": stats.reject_count,
    }
