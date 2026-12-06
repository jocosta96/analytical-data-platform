"""Load the company dimension for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    CompanyGoldLoad,
    CompanyGoldRequest,
    CompanyGoldStats,
)
from analytical_data_platform.engines.pandas_gold_companies import PandasCompanyGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    gold_export,
    gold_warehouse,
    silver_database,
)

logger = logging.getLogger(__name__)


class CompanyGoldJob:
    """Load the company dimension."""

    def __init__(self, load: CompanyGoldLoad) -> None:
        self._load = load

    def execute(self, request: CompanyGoldRequest) -> CompanyGoldStats:
        logger.info(
            "gold company load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_companies(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: CompanyGoldLoad | None = None,
) -> dict[str, object]:
    """Load ``dim_company`` from the current silver companies."""
    execution_date = logical_date.date()
    stats = CompanyGoldJob(load or PandasCompanyGold()).execute(
        CompanyGoldRequest(
            silver_database_path=silver_database(data_root),
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "dim_company.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Load the company dimension from the command line."""
    args = local_arguments("Load the company dimension for a logical date.", argv)
    payload = run_gold_companies(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: CompanyGoldStats) -> dict[str, object]:
    return {
        "dataset": "dim_company",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "table_checksum": stats.table_checksum,
        "silver_checksum": stats.silver_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "company_count": stats.company_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
