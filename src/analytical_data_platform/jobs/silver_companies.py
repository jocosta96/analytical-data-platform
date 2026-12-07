"""Transform bronze companies for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.silver import (
    CompanySilverRequest,
    CompanySilverStats,
    CompanySilverTransform,
)
from analytical_data_platform.engines.pandas_silver import PandasCompanySilver
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    bronze_run_paths,
    company_aliases_path,
    silver_database,
)

logger = logging.getLogger(__name__)


class CompanySilverJob:
    """Transform the company dataset."""

    def __init__(self, transform: CompanySilverTransform) -> None:
        self._transform = transform

    def execute(self, request: CompanySilverRequest) -> CompanySilverStats:
        logger.info(
            "silver transform started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
                "show_frames": request.show_frames,
            },
        )
        return self._transform.transform(request)


def run_silver_companies(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    show_frames: bool = False,
    transform: CompanySilverTransform | None = None,
) -> dict[str, object]:
    """Transform bronze companies for an Airflow logical date."""
    execution_date = logical_date.date()
    paths = bronze_run_paths(data_root, execution_date)
    stats = CompanySilverJob(transform or PandasCompanySilver()).execute(
        CompanySilverRequest(
            companies_bronze_path=paths.companies_bronze,
            aliases_path=company_aliases_path(data_root),
            database_path=silver_database(data_root),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            show_frames=show_frames,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Transform companies from the command line. Airflow does not call this."""
    args = local_arguments(
        "Transform silver companies for a logical date.",
        argv,
        show_frames=True,
    )
    payload = run_silver_companies(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
        show_frames=args.show_frames,
    )
    print_payload(payload)
    return 0


def _payload(stats: CompanySilverStats) -> dict[str, object]:
    return {
        "dataset": "companies",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "show_frames": stats.show_frames,
        "database_path": str(stats.database_path),
        "companies_checksum": stats.companies_checksum,
        "companies_bronze_checksum": stats.companies_bronze_checksum,
        "transformed_at": stats.transformed_at.isoformat(),
        "company_count": stats.company_count,
        "unmapped_industry_count": stats.unmapped_industry_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
