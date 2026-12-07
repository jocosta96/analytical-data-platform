"""Load ARR observations for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    ArrGoldLoad,
    ArrGoldRequest,
    ArrGoldStats,
)
from analytical_data_platform.engines.pandas_gold_arr import PandasArrGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    dead_letter_database,
    gold_export,
    gold_warehouse,
)

logger = logging.getLogger(__name__)


class ArrGoldJob:
    """Load ARR observations."""

    def __init__(self, load: ArrGoldLoad) -> None:
        self._load = load

    def execute(self, request: ArrGoldRequest) -> ArrGoldStats:
        logger.info(
            "gold ARR load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_arr_observations(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: ArrGoldLoad | None = None,
    full_refresh: bool = False,
) -> dict[str, object]:
    """Merge ``fact_arr_observation`` unless ``full_refresh`` replaces it."""
    execution_date = logical_date.date()
    stats = ArrGoldJob(load or PandasArrGold()).execute(
        ArrGoldRequest(
            warehouse_path=gold_warehouse(data_root),
            fact_export_path=gold_export(data_root, "fact_arr_observation.csv"),
            latest_export_path=gold_export(data_root, "latest_arr.csv"),
            quarterly_export_path=gold_export(data_root, "quarterly_arr.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            dead_letter_path=dead_letter_database(data_root),
            full_refresh=full_refresh,
        )
    )
    return _payload(stats, full_refresh=full_refresh)


def main(argv: Sequence[str] | None = None) -> int:
    """Load ARR observations from the command line."""
    args = local_arguments(
        "Load ARR observations for a logical date.",
        argv,
        full_refresh=True,
    )
    payload = run_gold_arr_observations(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
        full_refresh=bool(args.full_refresh),
    )
    print_payload(payload)
    return 0


def _payload(stats: ArrGoldStats, *, full_refresh: bool) -> dict[str, object]:
    return {
        "dataset": "fact_arr_observation",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "fact_export_path": str(stats.fact_export_path),
        "latest_export_path": str(stats.latest_export_path),
        "quarterly_export_path": str(stats.quarterly_export_path),
        "table_checksum": stats.table_checksum,
        "article_checksum": stats.article_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "observation_count": stats.observation_count,
        "companies_with_observations": stats.companies_with_observations,
        "latest_count": stats.latest_count,
        "quarterly_count": stats.quarterly_count,
        "dead_letter_path": str(stats.dead_letter_path),
        "dead_letter_checksum": stats.dead_letter_checksum,
        "dead_letter_count": stats.dead_letter_count,
        "full_refresh": full_refresh,
    }


if __name__ == "__main__":
    raise SystemExit(main())
