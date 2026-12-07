"""Load the date dimension for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    DateGoldLoad,
    DateGoldRequest,
    DateGoldStats,
)
from analytical_data_platform.engines.pandas_gold_dates import PandasDateGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    gold_export,
    gold_warehouse,
    silver_database,
)

logger = logging.getLogger(__name__)


class DateGoldJob:
    """Load the date dimension."""

    def __init__(self, load: DateGoldLoad) -> None:
        self._load = load

    def execute(self, request: DateGoldRequest) -> DateGoldStats:
        logger.info(
            "gold date load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_dates(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: DateGoldLoad | None = None,
) -> dict[str, object]:
    """Load ``dim_date`` from publication dates on silver articles."""
    execution_date = logical_date.date()
    stats = DateGoldJob(load or PandasDateGold()).execute(
        DateGoldRequest(
            silver_database_path=silver_database(data_root),
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "dim_date.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Load the date dimension from the command line."""
    args = local_arguments("Load the date dimension for a logical date.", argv)
    payload = run_gold_dates(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: DateGoldStats) -> dict[str, object]:
    return {
        "dataset": "dim_date",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "table_checksum": stats.table_checksum,
        "silver_checksum": stats.silver_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "date_count": stats.date_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
