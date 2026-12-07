"""Pandas engine that writes top-similar articles and their CSV."""

import logging
from collections.abc import Callable
from datetime import UTC, datetime

from analytical_data_platform.contracts.gold import (
    SimilarGoldLoad,
    SimilarGoldRequest,
    SimilarGoldStats,
)
from analytical_data_platform.engines.duckdb_gold import (
    rank_top_similar,
    replace_top_similar,
    write_csv,
)

logger = logging.getLogger(__name__)


class PandasSimilarGold(SimilarGoldLoad):
    """Write the three nearest articles for each stored embedding."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def load(self, request: SimilarGoldRequest) -> SimilarGoldStats:
        loaded_at = self._clock()
        ranked = rank_top_similar(request.warehouse_path, request.top_k)
        checksum = replace_top_similar(request.warehouse_path, ranked)
        exported = ranked
        if not exported.empty:
            exported = exported.sort_values(
                ["source_article_id", "rank"], kind="mergesort"
            )
        write_csv(exported, request.export_path)
        source_count = (
            0 if ranked.empty else int(ranked["source_article_id"].nunique())
        )
        stats = SimilarGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            table_checksum=checksum,
            loaded_at=loaded_at,
            recommendation_count=len(ranked),
            source_count=source_count,
        )
        logger.info(
            "gold similar articles loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "recommendation_count": stats.recommendation_count,
                "source_count": stats.source_count,
            },
        )
        return stats
