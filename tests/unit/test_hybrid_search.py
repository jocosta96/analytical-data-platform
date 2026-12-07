"""Hybrid filters for cosine search. The embedder is a fixed vector."""

import math
from datetime import date
from pathlib import Path

import duckdb

from analytical_data_platform.engines.similar_articles import (
    SimilarityFilters,
    find_similar_articles,
    find_similar_to_article,
)
from analytical_data_platform.rules.embeddings import EMBEDDING_DIMENSION

_MODEL_VERSION = "test-v1"


class QueryEmbedder:
    """Returns one fixed vector. Tests do not download a model."""

    model_name = "test-model"
    model_version = _MODEL_VERSION

    def __init__(self, vector: list[float]) -> None:
        self._vector = vector

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [self._vector for _text in texts]


def _unit(*weights: tuple[int, float]) -> list[float]:
    values = [0.0] * EMBEDDING_DIMENSION
    for index, weight in weights:
        values[index] = weight
    norm = math.sqrt(sum(item * item for item in values))
    return [item / norm for item in values]


def test_hybrid_example_or_strict_arr_and_excludes_source(tmp_path: Path) -> None:
    source = _unit((0, 1.0))
    category_only = _unit((0, 0.95), (1, 0.05))
    industry_only = _unit((0, 0.8), (1, 0.2))
    warehouse = tmp_path / "warehouse.duckdb"
    _write_warehouse(warehouse, source, category_only, industry_only)
    filters = SimilarityFilters(
        published_from=date(2022, 1, 1),
        published_to=date(2024, 12, 31),
        ai_related=True,
        arr_greater_than=50_000_000,
    )

    ranked = find_similar_articles(
        warehouse,
        "enterprise AI revenue growth",
        top_k=10,
        filters=filters,
        embedder=QueryEmbedder(source),
    )
    ids = [item.article_id for item in ranked]
    assert "by_category" in ids
    assert "by_industry" in ids
    assert "on_last_day" in ids
    assert "source" in ids
    assert "equal_arr" not in ids
    assert "neither" not in ids
    assert "too_early" not in ids
    assert "too_late" not in ids
    assert ids[0] == "source"
    scores = [item.similarity_score for item in ranked]
    assert scores == sorted(scores, reverse=True)

    by_article = find_similar_to_article(
        warehouse,
        "source",
        top_k=10,
        filters=filters,
    )
    article_ids = [item.article_id for item in by_article]
    assert "source" not in article_ids
    assert article_ids[0] == "by_category"
    assert "by_industry" in article_ids
    assert "equal_arr" not in article_ids
    assert "by_category" in article_ids

    inclusive = find_similar_articles(
        warehouse,
        "enterprise AI revenue growth",
        top_k=10,
        filters=SimilarityFilters(category="AI_ML", minimum_arr_usd=50_000_000),
        embedder=QueryEmbedder(source),
    )
    inclusive_ids = [item.article_id for item in inclusive]
    assert "equal_arr" in inclusive_ids
    assert "by_industry" not in inclusive_ids


def _write_warehouse(
    path: Path,
    source: list[float],
    category_only: list[float],
    industry_only: list[float],
) -> None:
    companies = [
        ("cat", "CatCo", "FINTECH"),
        ("ind", "IndCo", "AI_ML"),
        ("other", "OtherCo", "FINTECH"),
    ]
    articles = [
        ("source", "source", "cat", "AI_ML", date(2023, 6, 1), 80_000_000, source),
        (
            "by_category",
            "by category",
            "cat",
            "AI_ML",
            date(2023, 1, 15),
            50_000_001,
            category_only,
        ),
        (
            "by_industry",
            "by industry",
            "ind",
            "FINTECH",
            date(2024, 6, 1),
            60_000_000,
            industry_only,
        ),
        (
            "equal_arr",
            "equal arr",
            "cat",
            "AI_ML",
            date(2023, 3, 1),
            50_000_000,
            source,
        ),
        (
            "neither",
            "neither",
            "other",
            "FINTECH",
            date(2023, 3, 1),
            90_000_000,
            source,
        ),
        (
            "too_early",
            "too early",
            "cat",
            "AI_ML",
            date(2021, 12, 31),
            90_000_000,
            source,
        ),
        (
            "too_late",
            "too late",
            "cat",
            "AI_ML",
            date(2025, 1, 1),
            90_000_000,
            source,
        ),
        (
            "on_last_day",
            "last day",
            "cat",
            "AI_ML",
            date(2024, 12, 31),
            50_000_001,
            industry_only,
        ),
    ]
    connection = duckdb.connect(str(path))
    try:
        connection.execute(
            "CREATE TABLE dim_company ("
            "company_id VARCHAR, company_name VARCHAR, industry VARCHAR)"
        )
        connection.execute(
            "CREATE TABLE dim_article ("
            "article_id VARCHAR, title VARCHAR, company_id VARCHAR, "
            "category VARCHAR, published_date DATE, arr_usd BIGINT, "
            "company_size_category VARCHAR)"
        )
        connection.execute(
            "CREATE TABLE article_embeddings ("
            "article_id VARCHAR, model_version VARCHAR, "
            "embedding FLOAT[384], generated_at TIMESTAMPTZ)"
        )
        connection.executemany(
            "INSERT INTO dim_company VALUES (?, ?, ?)",
            companies,
        )
        for article_id, title, company_id, category, published, arr, vector in articles:
            connection.execute(
                "INSERT INTO dim_article VALUES (?, ?, ?, ?, ?, ?, NULL)",
                [article_id, title, company_id, category, published, arr],
            )
            connection.execute(
                "INSERT INTO article_embeddings "
                "(article_id, model_version, embedding, generated_at) "
                "SELECT ?, ?, ?::FLOAT[384], NULL",
                [article_id, _MODEL_VERSION, vector],
            )
    finally:
        connection.close()
