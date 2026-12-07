"""Pandas engine that writes the AI article CSV from modeled tables."""

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime

import pandas as pd

from analytical_data_platform.contracts.gold import (
    AiArticleExport,
    AiArticleExportRequest,
    AiArticleExportStats,
)
from analytical_data_platform.engines.duckdb_gold import (
    read_table,
    table_exists,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import (
    AI_EXPORT_COLUMNS,
    ARTICLE_EMBEDDINGS,
    DIM_ARTICLE,
    DIM_ARTICLE_COLUMNS,
    DIM_COMPANY,
    DIM_COMPANY_COLUMNS,
)
from analytical_data_platform.rules.ai_articles import (
    ai_article_eligible,
    ai_article_excluded_for_arr,
)

logger = logging.getLogger(__name__)
_EMBEDDING_COLUMNS = ("article_id", "embedding", "generated_at")


class PandasAiArticleExport(AiArticleExport):
    """Filter modeled articles into ``ai_articles_enriched.csv``."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def export(self, request: AiArticleExportRequest) -> AiArticleExportStats:
        loaded_at = self._clock()
        articles = read_table(request.warehouse_path, DIM_ARTICLE, DIM_ARTICLE_COLUMNS)
        companies = read_table(request.warehouse_path, DIM_COMPANY, DIM_COMPANY_COLUMNS)
        embeddings = _embeddings(request.warehouse_path)
        export, excluded = _export(articles, companies, embeddings)
        checksum = write_csv(export, request.export_path)
        stats = AiArticleExportStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            export_checksum=checksum,
            loaded_at=loaded_at,
            row_count=len(export),
            excluded_by_arr_count=excluded,
        )
        logger.info(
            "gold AI article export written",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "row_count": stats.row_count,
                "excluded_by_arr_count": stats.excluded_by_arr_count,
            },
        )
        return stats


def _embeddings(warehouse: object) -> pd.DataFrame:
    if not table_exists(warehouse, ARTICLE_EMBEDDINGS):  # type: ignore[arg-type]
        return pd.DataFrame(columns=["article_id", "embedding"])
    stored = read_table(warehouse, ARTICLE_EMBEDDINGS, _EMBEDDING_COLUMNS)  # type: ignore[arg-type]
    if stored.empty:
        return stored.loc[:, ["article_id", "embedding"]]
    ordered = stored.sort_values("generated_at", kind="mergesort")
    return ordered.drop_duplicates("article_id", keep="last").loc[
        :, ["article_id", "embedding"]
    ]


def _export(
    articles: pd.DataFrame,
    companies: pd.DataFrame,
    embeddings: pd.DataFrame,
) -> tuple[pd.DataFrame, int]:
    company_columns = [
        "company_id",
        "company_name",
        "industry",
        "founded_year",
        "headquarters",
        "employee_count",
        "is_public",
        "stock_ticker",
    ]
    joined = articles.merge(
        companies.loc[:, company_columns],
        on="company_id",
        how="left",
        validate="many_to_one",
        suffixes=("", "_company"),
    )
    if embeddings.empty:
        joined["embedding"] = pd.Series([None] * len(joined), dtype="object")
    else:
        joined = joined.merge(
            embeddings,
            on="article_id",
            how="left",
            validate="many_to_one",
        )
    industries = joined["industry"].tolist()
    eligible = [
        ai_article_eligible(category, industry, published, arr, status)
        for category, industry, published, arr, status in zip(
            joined["category"].tolist(),
            industries,
            joined["published_date"].tolist(),
            joined["arr_usd"].tolist(),
            joined["revenue_parse_status"].tolist(),
            strict=True,
        )
    ]
    excluded = sum(
        1
        for category, industry, published, arr, status in zip(
            joined["category"].tolist(),
            industries,
            joined["published_date"].tolist(),
            joined["arr_usd"].tolist(),
            joined["revenue_parse_status"].tolist(),
            strict=True,
        )
        if ai_article_excluded_for_arr(category, industry, published, arr, status)
    )
    selected = joined.loc[eligible].copy()
    if selected.empty:
        return pd.DataFrame(columns=list(AI_EXPORT_COLUMNS)), excluded
    canonical = selected["company_name"]
    original = selected["original_company_name"]
    selected["company_name"] = canonical.where(canonical.notna(), original)
    selected["embedding"] = [
        _embedding_cell(value) for value in selected["embedding"].tolist()
    ]
    exported = selected.loc[:, list(AI_EXPORT_COLUMNS)].sort_values(
        "article_id", kind="mergesort"
    )
    return exported.reset_index(drop=True), excluded


def _embedding_cell(value: object) -> str:
    if value is None:
        return ""
    try:
        if bool(pd.isna(value)):
            return ""
    except (TypeError, ValueError):
        pass
    if isinstance(value, str):
        return value
    if hasattr(value, "tolist"):
        value = value.tolist()
    return json.dumps(list(value))  # type: ignore[arg-type]
