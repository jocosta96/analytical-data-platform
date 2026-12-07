"""Load the article dimension for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    ArticleGoldLoad,
    ArticleGoldRequest,
    ArticleGoldStats,
)
from analytical_data_platform.engines.pandas_gold_articles import PandasArticleGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    dead_letter_database,
    gold_export,
    gold_warehouse,
    silver_database,
    unresolved_names_export,
)

logger = logging.getLogger(__name__)


class ArticleGoldJob:
    """Load the article dimension."""

    def __init__(self, load: ArticleGoldLoad) -> None:
        self._load = load

    def execute(self, request: ArticleGoldRequest) -> ArticleGoldStats:
        logger.info(
            "gold article load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_articles(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: ArticleGoldLoad | None = None,
    accept_threshold: int = 95,
    review_threshold: int = 85,
) -> dict[str, object]:
    """Match companies and load ``dim_article`` from current silver tables."""
    execution_date = logical_date.date()
    stats = ArticleGoldJob(load or PandasArticleGold()).execute(
        ArticleGoldRequest(
            silver_database_path=silver_database(data_root),
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "dim_article.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            dead_letter_path=dead_letter_database(data_root),
            unresolved_export_path=unresolved_names_export(data_root),
            accept_threshold=accept_threshold,
            review_threshold=review_threshold,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Load the article dimension from the command line."""
    args = local_arguments("Load the article dimension for a logical date.", argv)
    payload = run_gold_articles(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: ArticleGoldStats) -> dict[str, object]:
    return {
        "dataset": "dim_article",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "table_checksum": stats.table_checksum,
        "silver_checksum": stats.silver_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "article_count": stats.article_count,
        "matched_count": stats.matched_count,
        "ambiguous_count": stats.ambiguous_count,
        "unmatched_count": stats.unmatched_count,
        "valid_arr_count": stats.valid_arr_count,
        "invalid_or_missing_arr_count": stats.invalid_or_missing_arr_count,
        "dead_letter_path": str(stats.dead_letter_path),
        "dead_letter_checksum": stats.dead_letter_checksum,
        "dead_letter_count": stats.dead_letter_count,
        "unresolved_export_path": str(stats.unresolved_export_path),
    }


if __name__ == "__main__":
    raise SystemExit(main())
