"""Read similar articles from the warehouse. This is not a pipeline job.

Structured filters run in SQL before ``array_cosine_similarity`` ranks the
remaining rows. The function returns the small ranked list a caller asked for.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb

from analytical_data_platform.engines.pandas_gold_embeddings import (
    ArticleEmbedder,
    TextEmbedder,
)
from analytical_data_platform.errors import GoldInputError
from analytical_data_platform.rules.categories import AI_ML
from analytical_data_platform.rules.embeddings import is_valid_embedding

_QUERY = """
SELECT
    a.article_id,
    a.title,
    array_cosine_similarity(e.embedding, ?::FLOAT[384]) AS similarity_score
FROM article_embeddings AS e
INNER JOIN dim_article AS a
    ON e.article_id = a.article_id
LEFT JOIN dim_company AS c
    ON a.company_id = c.company_id
WHERE e.model_version = ?::VARCHAR
  AND (?::DATE IS NULL OR a.published_date >= ?::DATE)
  AND (?::DATE IS NULL OR a.published_date <= ?::DATE)
  AND (?::VARCHAR IS NULL OR a.category = ?::VARCHAR)
  AND (?::VARCHAR IS NULL OR c.industry = ?::VARCHAR)
  AND (?::VARCHAR IS NULL OR c.company_name = ?::VARCHAR)
  AND (?::BIGINT IS NULL OR a.arr_usd >= ?::BIGINT)
  AND (?::VARCHAR IS NULL OR a.company_size_category = ?::VARCHAR)
  AND (?::BIGINT IS NULL OR a.arr_usd > ?::BIGINT)
  AND (
        ?::INTEGER = 0
        OR a.category = ?::VARCHAR
        OR c.industry = ?::VARCHAR
      )
  AND (?::VARCHAR IS NULL OR a.article_id <> ?::VARCHAR)
ORDER BY similarity_score DESC, a.article_id
LIMIT ?
"""

_STORED_VECTOR = """
SELECT embedding, model_version
FROM article_embeddings
WHERE article_id = ?
ORDER BY generated_at DESC NULLS LAST, model_version DESC
LIMIT 1
"""


@dataclass(frozen=True)
class SimilarityFilters:
    """Structured filters applied before cosine ranking.

    ``minimum_arr_usd`` keeps ``arr_usd`` greater than or equal to the cutoff.
    ``arr_greater_than`` keeps ``arr_usd`` strictly above the cutoff.
    ``ai_related`` keeps a row when category or industry is ``AI_ML``.
    Equality filters on category and industry still apply when
    ``ai_related`` is false.
    """

    published_from: date | None = None
    published_to: date | None = None
    category: str | None = None
    industry: str | None = None
    company_name: str | None = None
    minimum_arr_usd: int | None = None
    company_size: str | None = None
    ai_related: bool = False
    arr_greater_than: int | None = None


@dataclass(frozen=True)
class SimilarArticle:
    """One ranked article for a query."""

    article_id: str
    title: str
    similarity_score: float


def find_similar_articles(
    warehouse_path: Path,
    query_text: str,
    *,
    top_k: int = 5,
    filters: SimilarityFilters | None = None,
    embedder: TextEmbedder | None = None,
) -> list[SimilarArticle]:
    """Embed ``query_text``, filter, then rank by cosine similarity."""
    if top_k < 1:
        raise ValueError("top_k must be at least 1.")
    model = embedder or ArticleEmbedder()
    vector = _query_vector(warehouse_path, model, query_text)
    return _ranked(
        warehouse_path,
        vector,
        model.model_version,
        top_k,
        filters,
        exclude_article_id=None,
    )


def find_similar_to_article(
    warehouse_path: Path,
    article_id: str,
    *,
    top_k: int = 5,
    filters: SimilarityFilters | None = None,
) -> list[SimilarArticle]:
    """Rank articles against one stored embedding.

    The query vector is the embedding already stored for ``article_id``.
    That article is excluded. Structured filters run before ranking.
    """
    if top_k < 1:
        raise ValueError("top_k must be at least 1.")
    if not article_id:
        raise ValueError("article_id is required.")
    if not warehouse_path.is_file():
        raise GoldInputError(str(warehouse_path), "Database file does not exist.")
    connection = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        vector, model_version = _stored_vector(connection, warehouse_path, article_id)
    finally:
        connection.close()
    return _ranked(
        warehouse_path,
        vector,
        model_version,
        top_k,
        filters,
        exclude_article_id=article_id,
    )


def _query_vector(
    warehouse_path: Path, embedder: TextEmbedder, query_text: str
) -> list[float]:
    vectors = embedder.embed([query_text])
    if len(vectors) != 1:
        raise GoldInputError(str(warehouse_path), "Query embedding is invalid.")
    vector = [float(item) for item in vectors[0]]
    if not is_valid_embedding(vector):
        raise GoldInputError(str(warehouse_path), "Query embedding is invalid.")
    return vector


def _ranked(
    warehouse_path: Path,
    vector: list[float],
    model_version: str,
    top_k: int,
    filters: SimilarityFilters | None,
    exclude_article_id: str | None,
) -> list[SimilarArticle]:
    if not warehouse_path.is_file():
        raise GoldInputError(str(warehouse_path), "Database file does not exist.")
    parameters = _parameters(filters, model_version, exclude_article_id)
    connection = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        rows = connection.execute(_QUERY, [vector, *parameters, top_k]).fetchall()
    except duckdb.CatalogException as exc:
        raise GoldInputError(str(warehouse_path), str(exc)) from exc
    finally:
        connection.close()
    return [
        SimilarArticle(
            article_id=str(article_id),
            title="" if title is None else str(title),
            similarity_score=float(score),
        )
        for article_id, title, score in rows
    ]


def _stored_vector(
    connection: duckdb.DuckDBPyConnection,
    warehouse_path: Path,
    article_id: str,
) -> tuple[list[float], str]:
    row = connection.execute(_STORED_VECTOR, [article_id]).fetchone()
    if row is None:
        raise GoldInputError(
            str(warehouse_path),
            "Article embedding was not found.",
        )
    vector = _coerce_vector(row[0])
    if vector is None or not is_valid_embedding(vector):
        raise GoldInputError(str(warehouse_path), "Article embedding is invalid.")
    return vector, str(row[1])


def _coerce_vector(value: object) -> list[float] | None:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        return None
    try:
        return [float(item) for item in value]
    except (TypeError, ValueError):
        return None


def _parameters(
    filters: SimilarityFilters | None,
    model_version: str,
    exclude_article_id: str | None,
) -> list[object]:
    selected = filters or SimilarityFilters()
    return [
        model_version,
        selected.published_from,
        selected.published_from,
        selected.published_to,
        selected.published_to,
        selected.category,
        selected.category,
        selected.industry,
        selected.industry,
        selected.company_name,
        selected.company_name,
        selected.minimum_arr_usd,
        selected.minimum_arr_usd,
        selected.company_size,
        selected.company_size,
        selected.arr_greater_than,
        selected.arr_greater_than,
        1 if selected.ai_related else 0,
        AI_ML,
        AI_ML,
        exclude_article_id,
        exclude_article_id,
    ]
