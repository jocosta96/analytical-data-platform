"""Ingest the daily conversion rate JSON for one logical date."""

from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path

from analytical_data_platform.contracts.ingest import (
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.engines.pandas_bronze import PandasBronzeIngest
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import bronze_run_paths


def run_bronze_conversion_rates_ingest(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    ingest: BronzeIngest | None = None,
) -> dict[str, object]:
    """Ingest conversion_rates.json for an Airflow logical date."""
    execution_date = logical_date.date()
    paths = bronze_run_paths(data_root, execution_date)
    stats = (ingest or PandasBronzeIngest()).ingest(
        IngestRequest(
            source=paths.conversion_rates_source,
            dataset_name="conversion_rates",
            bronze_path=paths.conversion_rates_bronze,
            rejects_path=paths.conversion_rates_rejects,
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
        )
    )
    return _payload(pipeline_id, execution_date, stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Ingest conversion rates from the command line. Airflow does not call this."""
    args = local_arguments("Ingest bronze conversion rates for a logical date.", argv)
    payload = run_bronze_conversion_rates_ingest(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(
    pipeline_id: str, execution_date: date, stats: IngestStats
) -> dict[str, object]:
    return {
        "dataset": "conversion_rates",
        "pipeline_id": pipeline_id,
        "execution_date": execution_date.isoformat(),
        "bronze_path": str(stats.bronze_path),
        "rejects_path": None if stats.rejects_path is None else str(stats.rejects_path),
        "source_path": stats.source_path,
        "source_checksum": stats.source_checksum,
        "source_modified_at": stats.source_modified_at.isoformat(),
        "record_count": stats.record_count,
        "reject_count": stats.reject_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
