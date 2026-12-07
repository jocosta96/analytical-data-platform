"""Write top-similar articles for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    SimilarGoldLoad,
    SimilarGoldRequest,
    SimilarGoldStats,
)
from analytical_data_platform.engines.pandas_gold_similar import PandasSimilarGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import gold_export, gold_warehouse

logger = logging.getLogger(__name__)


class SimilarGoldJob:
    """Write top-similar articles."""

    def __init__(self, load: SimilarGoldLoad) -> None:
        self._load = load

    def execute(self, request: SimilarGoldRequest) -> SimilarGoldStats:
        logger.info(
            "gold similar-articles load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_similar_articles(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: SimilarGoldLoad | None = None,
) -> dict[str, object]:
    """Rank stored embeddings and write ``top_similar_articles.csv``."""
    execution_date = logical_date.date()
    stats = SimilarGoldJob(load or PandasSimilarGold()).execute(
        SimilarGoldRequest(
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "top_similar_articles.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Write top-similar articles from the command line."""
    args = local_arguments("Write top-similar articles for a logical date.", argv)
    payload = run_gold_similar_articles(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: SimilarGoldStats) -> dict[str, object]:
    return {
        "dataset": "top_similar_articles",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "table_checksum": stats.table_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "recommendation_count": stats.recommendation_count,
        "source_count": stats.source_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
