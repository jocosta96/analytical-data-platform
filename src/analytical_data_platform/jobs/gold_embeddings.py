"""Generate article embeddings for one logical date."""

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.contracts.gold import (
    EmbeddingGoldLoad,
    EmbeddingGoldRequest,
    EmbeddingGoldStats,
)
from analytical_data_platform.engines.pandas_gold_embeddings import PandasEmbeddingGold
from analytical_data_platform.jobs.local_run import local_arguments, print_payload
from analytical_data_platform.jobs.partitions import (
    dead_letter_database,
    gold_export,
    gold_warehouse,
    silver_database,
)

logger = logging.getLogger(__name__)


class EmbeddingGoldJob:
    """Generate article embeddings."""

    def __init__(self, load: EmbeddingGoldLoad) -> None:
        self._load = load

    def execute(self, request: EmbeddingGoldRequest) -> EmbeddingGoldStats:
        logger.info(
            "gold embedding load started",
            extra={
                "pipeline_id": request.pipeline_id,
                "execution_date": request.execution_date.isoformat(),
            },
        )
        return self._load.load(request)


def run_gold_embeddings(
    logical_date: datetime,
    pipeline_id: str,
    data_root: Path,
    *,
    load: EmbeddingGoldLoad | None = None,
) -> dict[str, object]:
    """Embed silver articles and write ``article_embeddings.csv``."""
    execution_date = logical_date.date()
    stats = EmbeddingGoldJob(load or PandasEmbeddingGold()).execute(
        EmbeddingGoldRequest(
            silver_database_path=silver_database(data_root),
            warehouse_path=gold_warehouse(data_root),
            export_path=gold_export(data_root, "article_embeddings.csv"),
            batch_id=pipeline_id,
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            dead_letter_path=dead_letter_database(data_root),
        )
    )
    return _payload(stats)


def main(argv: Sequence[str] | None = None) -> int:
    """Generate embeddings from the command line."""
    args = local_arguments("Generate article embeddings for a logical date.", argv)
    payload = run_gold_embeddings(
        logical_date=args.date,
        pipeline_id=args.pipeline_id,
        data_root=args.data_root,
    )
    print_payload(payload)
    return 0


def _payload(stats: EmbeddingGoldStats) -> dict[str, object]:
    return {
        "dataset": "article_embeddings",
        "pipeline_id": stats.pipeline_id,
        "batch_id": stats.batch_id,
        "execution_date": stats.execution_date.isoformat(),
        "warehouse_path": str(stats.warehouse_path),
        "export_path": str(stats.export_path),
        "table_checksum": stats.table_checksum,
        "silver_checksum": stats.silver_checksum,
        "loaded_at": stats.loaded_at.isoformat(),
        "model_name": stats.model_name,
        "model_version": stats.model_version,
        "generated_count": stats.generated_count,
        "reused_count": stats.reused_count,
        "invalid_count": stats.invalid_count,
        "dead_letter_path": str(stats.dead_letter_path),
        "dead_letter_checksum": stats.dead_letter_checksum,
        "dead_letter_count": stats.dead_letter_count,
    }


if __name__ == "__main__":
    raise SystemExit(main())
