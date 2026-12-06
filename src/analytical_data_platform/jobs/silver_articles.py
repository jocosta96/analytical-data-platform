"""Transform bronze articles for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.silver import (
    ArticleSilverRequest,
    ArticleSilverStats,
    ArticleSilverTransform,
)
from analytical_data_platform.engines.pandas_silver import PandasArticleSilver
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import bronze_run_paths, silver_database

logger = logging.getLogger(__name__)


class ArticleSilverJob:
    """Transform the article dataset."""

    def __init__(self, transform: ArticleSilverTransform) -> None:
        self._transform = transform

    def execute(self, request: ArticleSilverRequest) -> ArticleSilverStats:
        logger.info(
            "silver transform started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
                "show_frames": request.show_frames,
            },
        )
        return self._transform.transform(request)


def run_silver_articles(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    show_frames: bool = False,
    transform: ArticleSilverTransform | None = None,
) -> dict[str, object]:
    """Transform bronze articles for an Airflow logical date.

    The original company name stays on the article. Company matching is a later
    star-schema join. ``show_frames`` logs each article DataFrame when true.
    """
    execution_date = logical_date.date()
    paths = bronze_run_paths(data_root, execution_date)
    stats = ArticleSilverJob(transform or PandasArticleSilver()).execute(
        ArticleSilverRequest(
            articles_bronze_path=paths.articles_bronze,
            conversion_rates_bronze_path=paths.conversion_rates_bronze,
            database_path=silver_database(data_root),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            show_frames=show_frames,
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Transform articles from the command line. Airflow does not call this."""
    args = local_arguments(
        "Transform silver articles for a logical date.",
        argv,
        show_frames=True,
    )
    payload = run_silver_articles(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
        show_frames=args.show_frames,
    )
    print_payload(payload)
    return 0


def _payload(stats: ArticleSilverStats) -> dict[str, object]:
    return {
        "dataset": "articles",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "show_frames": stats.show_frames,
        "database_path": str(stats.database_path),
        "articles_checksum": stats.articles_checksum,
        "articles_bronze_checksum": stats.articles_bronze_checksum,
        "conversion_rates_bronze_checksum": stats.conversion_rates_bronze_checksum,
        "transformed_at": stats.transformed_at.isoformat(),
        "article_count": stats.article_count,
        "valid_revenue_count": stats.valid_revenue_count,
        "missing_revenue_count": stats.missing_revenue_count,
        "undisclosed_revenue_count": stats.undisclosed_revenue_count,
        "invalid_revenue_count": stats.invalid_revenue_count,
        "unsupported_currency_count": stats.unsupported_currency_count,
        "valid_date_count": stats.valid_date_count,
        "missing_date_count": stats.missing_date_count,
        "invalid_date_count": stats.invalid_date_count,
        "unmapped_category_count": stats.unmapped_category_count,
        "ai_related_count": stats.ai_related_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
