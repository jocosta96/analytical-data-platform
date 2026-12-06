"""Pandas engine that writes article embeddings and their CSV."""

import json
import logging
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Protocol

import pandas as pd

from analytical_data_platform.contracts.gold import (
    EmbeddingGoldLoad,
    EmbeddingGoldRequest,
    EmbeddingGoldStats,
)
from analytical_data_platform.engines.duckdb_gold import (
    checksum_frame,
    read_table,
    replace_embeddings,
    table_exists,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import ARTICLE_EMBEDDINGS
from analytical_data_platform.rules.embeddings import (
    EMBEDDING_DIMENSION,
    MODEL_NAME,
    embedding_content_hash,
    embedding_text,
    is_valid_embedding,
)

logger = logging.getLogger(__name__)
_SILVER_ARTICLES = "articles"
_ARTICLE_COLUMNS = ("article_id", "title", "summary")
_STORED_COLUMNS = (
    "article_id",
    "model_name",
    "model_version",
    "embedding_dimension",
    "embedding",
    "content_hash",
    "generated_at",
)


class TextEmbedder(Protocol):
    """One model that turns article text into vectors."""

    model_name: str
    model_version: str

    def embed(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        """Return one vector per text."""


class ArticleEmbedder:
    """Loads one sentence-transformers model and returns normalized vectors."""

    def __init__(self, model_name: str = MODEL_NAME) -> None:
        self.model_name = model_name
        self.model_version = version("sentence-transformers")
        self._model: object | None = None

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        if self._model is None:
            from sentence_transformers import SentenceTransformer

            self._model = SentenceTransformer(self.model_name)
        encoded = self._model.encode(list(texts), normalize_embeddings=True)  # type: ignore[attr-defined]
        return [row.tolist() for row in encoded]


class PandasEmbeddingGold(EmbeddingGoldLoad):
    """Embed every silver article, reusing an unchanged vector."""

    def __init__(
        self,
        clock: Callable[[], datetime] | None = None,
        embedder: TextEmbedder | None = None,
    ) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        self._embedder = embedder or ArticleEmbedder()

    def load(self, request: EmbeddingGoldRequest) -> EmbeddingGoldStats:
        loaded_at = self._clock()
        articles = read_table(
            request.silver_database_path, _SILVER_ARTICLES, _ARTICLE_COLUMNS
        )
        existing = _existing(request.warehouse_path)
        stored, generated, reused, invalid = _embed(
            articles,
            existing,
            self._embedder,
            loaded_at,
        )
        checksum = replace_embeddings(request.warehouse_path, stored)
        export = stored.copy()
        if not export.empty:
            export["embedding"] = [
                json.dumps(vector) for vector in export["embedding"].tolist()
            ]
            export = export.sort_values(
                ["article_id", "model_version"], kind="mergesort"
            )
        write_csv(export, request.export_path)
        stats = EmbeddingGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            table_checksum=checksum,
            silver_checksum=checksum_frame(articles, "article_id"),
            loaded_at=loaded_at,
            model_name=self._embedder.model_name,
            model_version=self._embedder.model_version,
            generated_count=generated,
            reused_count=reused,
            invalid_count=invalid,
        )
        logger.info(
            "gold embeddings loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "generated_count": stats.generated_count,
                "reused_count": stats.reused_count,
                "invalid_count": stats.invalid_count,
            },
        )
        return stats


def _existing(warehouse: Path) -> pd.DataFrame:
    if not table_exists(warehouse, ARTICLE_EMBEDDINGS):
        return pd.DataFrame(columns=list(_STORED_COLUMNS))
    return read_table(warehouse, ARTICLE_EMBEDDINGS, _STORED_COLUMNS)


def _embed(
    articles: pd.DataFrame,
    existing: pd.DataFrame,
    embedder: TextEmbedder,
    generated_at: datetime,
) -> tuple[pd.DataFrame, int, int, int]:
    columns = list(_STORED_COLUMNS)
    if articles.empty:
        return pd.DataFrame(columns=columns), 0, 0, 0
    deduped = articles.drop_duplicates(subset=["article_id"], keep="last")
    stored_by_key = {
        (str(article_id), str(model_version)): (content_hash, embedding)
        for article_id, model_version, content_hash, embedding in zip(
            existing["article_id"].tolist() if not existing.empty else [],
            existing["model_version"].tolist() if not existing.empty else [],
            existing["content_hash"].tolist() if not existing.empty else [],
            existing["embedding"].tolist() if not existing.empty else [],
            strict=True,
        )
    }
    pending_ids: list[str] = []
    pending_hashes: list[str] = []
    pending_texts: list[str] = []
    reused_rows: list[dict[str, object]] = []
    for article_id, title, summary in zip(
        deduped["article_id"].tolist(),
        deduped["title"].tolist(),
        deduped["summary"].tolist(),
        strict=True,
    ):
        content_hash = embedding_content_hash(_clean(title), _clean(summary))
        key = (str(article_id), embedder.model_version)
        cached = stored_by_key.get(key)
        if cached is not None and cached[0] == content_hash:
            reused_rows.append(
                _row(
                    str(article_id),
                    embedder,
                    content_hash,
                    _plain_vector(cached[1]),
                    generated_at,
                )
            )
            continue
        pending_ids.append(str(article_id))
        pending_hashes.append(content_hash)
        pending_texts.append(embedding_text(_clean(title), _clean(summary)))
    vectors = embedder.embed(pending_texts)
    generated_rows: list[dict[str, object]] = []
    invalid = 0
    for article_id, content_hash, vector in zip(
        pending_ids, pending_hashes, vectors, strict=True
    ):
        plain = [float(item) for item in vector]
        if not is_valid_embedding(plain):
            invalid += 1
            continue
        generated_rows.append(
            _row(article_id, embedder, content_hash, plain, generated_at)
        )
    rows = reused_rows + generated_rows
    frame = (
        pd.DataFrame(rows, columns=columns) if rows else pd.DataFrame(columns=columns)
    )
    return frame, len(generated_rows), len(reused_rows), invalid


def _row(
    article_id: str,
    embedder: TextEmbedder,
    content_hash: str,
    vector: list[float],
    generated_at: datetime,
) -> dict[str, object]:
    return {
        "article_id": article_id,
        "model_name": embedder.model_name,
        "model_version": embedder.model_version,
        "embedding_dimension": EMBEDDING_DIMENSION,
        "embedding": vector,
        "content_hash": content_hash,
        "generated_at": generated_at,
    }


def _plain_vector(value: object) -> list[float]:
    if isinstance(value, str):
        parsed = json.loads(value)
        return [float(item) for item in parsed]
    if hasattr(value, "tolist"):
        value = value.tolist()
    return [float(item) for item in value]  # type: ignore[union-attr]


def _clean(value: object) -> str | None:
    if value is None:
        return None
    try:
        if bool(pd.isna(value)):
            return None
    except (TypeError, ValueError):
        return str(value)
    return str(value)
