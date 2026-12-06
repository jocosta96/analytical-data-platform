"""Export the AI article CSV for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    AiArticleExport,
    AiArticleExportRequest,
    AiArticleExportStats,
)
from analytical_data_platform.engines.pandas_gold_ai_export import PandasAiArticleExport
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import gold_export, gold_warehouse

logger = logging.getLogger(__name__)


class AiArticleExportJob:
    """Export AI articles."""

    def __init__(self, export: AiArticleExport) -> None:
        self._export = export

    def execute(self, request: AiArticleExportRequest) -> AiArticleExportStats:
        logger.info(
            "gold AI export started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._export.export(request)


def run_gold_ai_articles(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    export: AiArticleExport | None = None,
) -> dict[str, object]:
    """Write ``ai_articles_enriched.csv`` from the modeled warehouse."""
    execution_date = logical_date.date()
    stats = AiArticleExportJob(export or PandasAiArticleExport()).execute(
        AiArticleExportRequest(
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "ai_articles_enriched.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Export AI articles from the command line."""
    args = local_arguments("Export AI articles for a logical date.", argv)
    payload = run_gold_ai_articles(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: AiArticleExportStats) -> dict[str, object]:
    return {
        "dataset": "ai_articles_enriched",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "export_checksum": stats.export_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "row_count": stats.row_count,
        "excluded_by_arr_count": stats.excluded_by_arr_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
