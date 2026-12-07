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
WHERE {predicates}
ORDER BY similarity_score DESC, a.article_id
LIMIT ?
"""


@dataclass(frozen=True)
class SimilarityFilters:
    """Structured filters applied before cosine ranking."""

    published_from: date | None = None
    published_to: date | None = None
    category: str | None = None
    industry: str | None = None
    company_name: str | None = None
    minimum_arr_usd: int | None = None
    company_size: str | None = None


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
    predicates, parameters = _predicates(filters, model.model_version)
    sql = _QUERY.format(predicates=predicates)
    if not warehouse_path.is_file():
        raise GoldInputError(str(warehouse_path), "Database file does not exist.")
    connection = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        rows = connection.execute(sql, [vector, *parameters, top_k]).fetchall()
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


def _predicates(
    filters: SimilarityFilters | None, model_version: str
) -> tuple[str, list[object]]:
    clauses = ["e.model_version = ?"]
    parameters: list[object] = [model_version]
    if filters is None:
        return " AND ".join(clauses), parameters
    if filters.published_from is not None:
        clauses.append("a.published_date >= ?")
        parameters.append(filters.published_from)
    if filters.published_to is not None:
        clauses.append("a.published_date <= ?")
        parameters.append(filters.published_to)
    if filters.category is not None:
        clauses.append("a.category = ?")
        parameters.append(filters.category)
    if filters.industry is not None:
        clauses.append("c.industry = ?")
        parameters.append(filters.industry)
    if filters.company_name is not None:
        clauses.append("c.company_name = ?")
        parameters.append(filters.company_name)
    if filters.minimum_arr_usd is not None:
        clauses.append("a.arr_usd >= ?")
        parameters.append(filters.minimum_arr_usd)
    if filters.company_size is not None:
        clauses.append("a.company_size_category = ?")
        parameters.append(filters.company_size)
    return " AND ".join(clauses), parameters
