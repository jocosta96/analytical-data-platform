"""Contract for top-similar articles and filtered cosine search."""

import math
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pandas as pd

from analytical_data_platform.contracts.gold import (
    ArticleGoldRequest,
    CompanyGoldRequest,
    DateGoldRequest,
    EmbeddingGoldRequest,
    SimilarGoldRequest,
)
from analytical_data_platform.engines.pandas_gold_articles import PandasArticleGold
from analytical_data_platform.engines.pandas_gold_companies import PandasCompanyGold
from analytical_data_platform.engines.pandas_gold_dates import PandasDateGold
from analytical_data_platform.engines.pandas_gold_embeddings import PandasEmbeddingGold
from analytical_data_platform.engines.pandas_gold_similar import PandasSimilarGold
from analytical_data_platform.engines.similar_articles import (
    SimilarityFilters,
    find_similar_articles,
)
from analytical_data_platform.rules.companies import company_id_for
from analytical_data_platform.rules.embeddings import EMBEDDING_DIMENSION

FIXED_TIME = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
EXECUTION_DATE = date(2026, 12, 6)
_IDS = ("near", "mid", "far", "other")


class KnownEmbedder:
    """Maps embedding text to a fixed vector. Tests do not download a model."""

    model_name = "test-model"
    model_version = "test-v1"

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [_VECTORS[text] for text in texts]


class QueryEmbedder:
    model_name = "test-model"
    model_version = "test-v1"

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


_VECTORS = {
    "near. Body": _unit((0, 1.0)),
    "mid. Body": _unit((0, 0.9), (1, 0.1)),
    "far. Body": _unit((1, 1.0)),
    "other. Body": _unit((2, 1.0)),
}


def test_top_similar_excludes_self_and_filters_before_ranking(tmp_path: Path) -> None:
    silver = _write_silver(tmp_path)
    warehouse = tmp_path / "warehouse.duckdb"
    exports = tmp_path / "exports"
    dlq = tmp_path / "dlq"
    PandasCompanyGold(clock=lambda: FIXED_TIME).load(
        _company_request(silver, warehouse, exports)
    )
    PandasDateGold(clock=lambda: FIXED_TIME).load(
        _date_request(silver, warehouse, exports)
    )
    PandasArticleGold(clock=lambda: FIXED_TIME).load(
        _article_request(silver, warehouse, exports, dlq)
    )
    PandasEmbeddingGold(clock=lambda: FIXED_TIME, embedder=KnownEmbedder()).load(
        _embedding_request(silver, warehouse, exports, dlq)
    )
    stats = PandasSimilarGold(clock=lambda: FIXED_TIME).load(
        SimilarGoldRequest(
            warehouse_path=warehouse,
            export_path=exports / "top_similar_articles.csv",
            batch_id="gold-batch",
            pipeline_id="gold-pipeline",
            execution_date=EXECUTION_DATE,
        )
    )

    assert not hasattr(stats, "records")
    assert stats.recommendation_count == 12
    assert stats.source_count == 4
    ranked = _frame(
        warehouse,
        """
        SELECT source_article_id, rank, recommended_article_id, similarity_score
        FROM top_similar_articles
        ORDER BY source_article_id, rank
        """,
    )
    assert set(ranked["source_article_id"]) == set(_IDS)
    assert not (ranked["source_article_id"] == ranked["recommended_article_id"]).any()
    for source, group in ranked.groupby("source_article_id", sort=False):
        ordered = group.sort_values("rank")
        assert ordered["rank"].tolist() == [1, 2, 3]
        scores = [float(score) for score in ordered["similarity_score"].tolist()]
        assert scores == sorted(scores, reverse=True)
        expected = _expected_neighbors(str(source))
        assert ordered["recommended_article_id"].tolist() == expected
    exported = pd.read_csv(exports / "top_similar_articles.csv")
    assert list(exported.columns) == [
        "source_article_id",
        "rank",
        "recommended_article_id",
        "similarity_score",
    ]

    unfiltered = find_similar_articles(
        warehouse,
        "growth",
        top_k=3,
        embedder=QueryEmbedder(_VECTORS["mid. Body"]),
    )
    assert unfiltered[0].article_id == "mid"
    filtered = find_similar_articles(
        warehouse,
        "growth",
        top_k=3,
        filters=SimilarityFilters(minimum_arr_usd=75_000_000),
        embedder=QueryEmbedder(_VECTORS["mid. Body"]),
    )
    filtered_ids = [item.article_id for item in filtered]
    assert "mid" not in filtered_ids
    assert filtered_ids[0] == "near"
    by_category = find_similar_articles(
        warehouse,
        "growth",
        top_k=3,
        filters=SimilarityFilters(category="AI_ML"),
        embedder=QueryEmbedder(_VECTORS["near. Body"]),
    )
    assert by_category[0].article_id == "mid"
    assert "near" not in {item.article_id for item in by_category}


def _expected_neighbors(source: str) -> list[str]:
    source_vector = _VECTORS[f"{source}. Body"]
    scored = []
    for article_id in _IDS:
        if article_id == source:
            continue
        other = _VECTORS[f"{article_id}. Body"]
        score = sum(left * right for left, right in zip(source_vector, other, strict=True))
        scored.append((-score, article_id))
    scored.sort()
    return [article_id for _score, article_id in scored[:3]]


def _company_request(
    silver: Path, warehouse: Path, exports: Path
) -> CompanyGoldRequest:
    return CompanyGoldRequest(
        silver_database_path=silver,
        warehouse_path=warehouse,
        export_path=exports / "dim_company.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
    )


def _date_request(silver: Path, warehouse: Path, exports: Path) -> DateGoldRequest:
    return DateGoldRequest(
        silver_database_path=silver,
        warehouse_path=warehouse,
        export_path=exports / "dim_date.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
    )


def _article_request(
    silver: Path, warehouse: Path, exports: Path, dlq: Path
) -> ArticleGoldRequest:
    return ArticleGoldRequest(
        silver_database_path=silver,
        warehouse_path=warehouse,
        export_path=exports / "dim_article.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
        dead_letter_path=dlq / "dead_letters.duckdb",
        unresolved_export_path=dlq / "exports" / "unresolved_company_names.csv",
    )


def _embedding_request(
    silver: Path, warehouse: Path, exports: Path, dlq: Path
) -> EmbeddingGoldRequest:
    return EmbeddingGoldRequest(
        silver_database_path=silver,
        warehouse_path=warehouse,
        export_path=exports / "article_embeddings.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
        dead_letter_path=dlq / "dead_letters.duckdb",
    )


def _write_silver(tmp_path: Path) -> Path:
    database = tmp_path / "silver.duckdb"
    companies = pd.DataFrame(
        [
            {
                "company_id": company_id_for("NearCo"),
                "company_name": "NearCo",
                "industry": "FINTECH",
                "founded_year": 2015,
                "headquarters": "Austin",
                "employee_count": 100,
                "is_public": False,
                "stock_ticker": None,
                "aliases": None,
            },
            {
                "company_id": company_id_for("MidCo"),
                "company_name": "MidCo",
                "industry": "AI_ML",
                "founded_year": 2010,
                "headquarters": "Boston",
                "employee_count": 20000,
                "is_public": True,
                "stock_ticker": "MID",
                "aliases": None,
            },
        ]
    )
    rows = [
        ("near", "NearCo", "FINTECH", date(2023, 1, 1), 90_000_000),
        ("mid", "MidCo", "AI_ML", date(2024, 6, 1), 60_000_000),
        ("far", "MidCo", "AI_ML", date(2023, 3, 1), 80_000_000),
        ("other", "MidCo", "AI_ML", date(2022, 2, 1), 70_000_000),
    ]
    articles = pd.DataFrame(
        [
            {
                "article_id": article_id,
                "title": article_id,
                "company_name": company,
                "published_date": published,
                "category": category,
                "original_category": category,
                "summary": "Body",
                "url": f"http://{article_id}",
                "original_revenue": "reported",
                "arr_usd": arr,
                "revenue_currency": "USD",
                "conversion_rate": 1,
                "revenue_parse_status": "VALID",
                "source_file": "tech_news.csv",
                "source_checksum": "abc",
                "pipeline_id": "bronze",
            }
            for article_id, company, category, published, arr in rows
        ]
    )
    _store(database, "companies", companies)
    _store(database, "articles", articles)
    return database


def _store(database: Path, table: str, frame: pd.DataFrame) -> None:
    statements = {
        "articles": "CREATE OR REPLACE TABLE articles AS SELECT * FROM incoming",
        "companies": "CREATE OR REPLACE TABLE companies AS SELECT * FROM incoming",
    }
    database.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(database))
    try:
        connection.register("incoming", frame)
        connection.execute(statements[table])
    finally:
        connection.close()


def _frame(database: Path, sql: str) -> pd.DataFrame:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return connection.execute(sql).fetchdf()
    finally:
        connection.close()
