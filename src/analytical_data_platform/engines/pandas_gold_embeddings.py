"""Pandas engine that writes article embeddings and their CSV."""

import json
import logging
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Protocol

import pandas as pd

from analytical_data_platform.contracts.gold import (
    EmbeddingGoldLoad,
    EmbeddingGoldRequest,
    EmbeddingGoldStats,
)
from analytical_data_platform.engines.duckdb_dead_letters import (
    PHASE_GOLD,
    DeadLetter,
    replace_dead_letter_slice,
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
    INVALID_EMBEDDING,
    MODEL_NAME,
    MODEL_REVISION,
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

    def __init__(
        self,
        model_name: str = MODEL_NAME,
        model_version: str = MODEL_REVISION,
    ) -> None:
        self.model_name = model_name
        self.model_version = model_version
        self._model: object | None = None

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        if self._model is None:
            from sentence_transformers import SentenceTransformer

            self._model = SentenceTransformer(
                self.model_name, revision=self.model_version
            )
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
        stored, generated, reused, invalid_ids = _embed(
            articles,
            existing,
            self._embedder,
            loaded_at,
        )
        checksum = replace_embeddings(request.warehouse_path, stored)
        dead_count, dead_checksum = replace_dead_letter_slice(
            request.dead_letter_path,
            phase=PHASE_GOLD,
            dataset=ARTICLE_EMBEDDINGS,
            records=_invalid_letters(
                invalid_ids,
                batch_id=request.batch_id,
                pipeline_id=request.pipeline_id,
                execution_date=request.execution_date,
                recorded_at=loaded_at,
            ),
        )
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
            invalid_count=len(invalid_ids),
            dead_letter_path=request.dead_letter_path,
            dead_letter_checksum=dead_checksum,
            dead_letter_count=dead_count,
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
) -> tuple[pd.DataFrame, int, int, list[str]]:
    columns = list(_STORED_COLUMNS)
    if articles.empty:
        return pd.DataFrame(columns=columns), 0, 0, []
    deduped = articles.drop_duplicates(subset=["article_id"], keep="last")
    stored_by_key = _stored_by_key(existing)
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
                    cached[2],
                )
            )
            continue
        pending_ids.append(str(article_id))
        pending_hashes.append(content_hash)
        pending_texts.append(embedding_text(_clean(title), _clean(summary)))
    vectors = embedder.embed(pending_texts)
    generated_rows: list[dict[str, object]] = []
    invalid_ids: list[str] = []
    for article_id, content_hash, vector in zip(
        pending_ids, pending_hashes, vectors, strict=True
    ):
        plain = [float(item) for item in vector]
        if not is_valid_embedding(plain):
            invalid_ids.append(article_id)
            continue
        generated_rows.append(
            _row(article_id, embedder, content_hash, plain, generated_at)
        )
    rows = reused_rows + generated_rows
    frame = (
        pd.DataFrame(rows, columns=columns) if rows else pd.DataFrame(columns=columns)
    )
    return frame, len(generated_rows), len(reused_rows), invalid_ids


def _stored_by_key(
    existing: pd.DataFrame,
) -> dict[tuple[str, str], tuple[object, object, datetime]]:
    if existing.empty:
        return {}
    stored: dict[tuple[str, str], tuple[object, object, datetime]] = {}
    for article_id, model_version, content_hash, embedding, generated_at in zip(
        existing["article_id"].tolist(),
        existing["model_version"].tolist(),
        existing["content_hash"].tolist(),
        existing["embedding"].tolist(),
        existing["generated_at"].tolist(),
        strict=True,
    ):
        stored[(str(article_id), str(model_version))] = (
            content_hash,
            embedding,
            generated_at,
        )
    return stored


def _invalid_letters(
    article_ids: Sequence[str],
    *,
    batch_id: str,
    pipeline_id: str,
    execution_date: date,
    recorded_at: datetime,
) -> list[DeadLetter]:
    letters: list[DeadLetter] = []
    for article_id in article_ids:
        letters.append(
            DeadLetter(
                reason_code=INVALID_EMBEDDING,
                entity_id=article_id,
                batch_id=batch_id,
                pipeline_id=pipeline_id,
                execution_date=execution_date,
                recorded_at=recorded_at,
                payload=json.dumps(
                    {"article_id": article_id},
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            )
        )
    return letters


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
