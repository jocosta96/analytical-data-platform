import hashlib
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pandas as pd

from analytical_data_platform.contracts.gold import (
    AiArticleExportRequest,
    ArrGoldRequest,
    ArticleGoldRequest,
    CompanyGoldRequest,
    DateGoldRequest,
    EmbeddingGoldRequest,
)
from analytical_data_platform.engines.gold_schema import AI_EXPORT_COLUMNS
from analytical_data_platform.engines.pandas_gold_ai_export import PandasAiArticleExport
from analytical_data_platform.engines.pandas_gold_arr import PandasArrGold
from analytical_data_platform.engines.pandas_gold_articles import PandasArticleGold
from analytical_data_platform.engines.pandas_gold_companies import PandasCompanyGold
from analytical_data_platform.engines.pandas_gold_dates import PandasDateGold
from analytical_data_platform.engines.pandas_gold_embeddings import PandasEmbeddingGold
from analytical_data_platform.rules.companies import company_id_for
from analytical_data_platform.rules.embeddings import EMBEDDING_DIMENSION

FIXED_TIME = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
EXECUTION_DATE = date(2026, 12, 6)


class FixedEmbedder:
    """Deterministic 384-float vectors. Tests do not download a model."""

    model_name = "test-model"
    model_version = "test-v1"

    def embed(self, texts: list[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        for text in texts:
            seed = int(hashlib.sha256(text.encode("utf-8")).hexdigest()[:8], 16)
            raw = [0.0] * EMBEDDING_DIMENSION
            raw[0] = 3.0
            raw[1] = (seed % 1000) / 1000
            norm = sum(item * item for item in raw) ** 0.5
            vectors.append([item / norm for item in raw])
        return vectors


class InvalidEmbedder:
    model_name = "test-model"
    model_version = "test-v1"

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [[1.0] for _text in texts]


def test_gold_models_arr_and_exports_without_returning_rows(tmp_path: Path) -> None:
    silver = _write_silver(tmp_path)
    warehouse = tmp_path / "warehouse.duckdb"
    exports = tmp_path / "exports"
    companies = PandasCompanyGold(clock=lambda: FIXED_TIME)
    dates = PandasDateGold(clock=lambda: FIXED_TIME)
    articles = PandasArticleGold(clock=lambda: FIXED_TIME)
    arr = PandasArrGold(clock=lambda: FIXED_TIME)
    embeddings = PandasEmbeddingGold(clock=lambda: FIXED_TIME, embedder=FixedEmbedder())
    ai_export = PandasAiArticleExport(clock=lambda: FIXED_TIME)

    dlq = tmp_path / "dlq"
    company_stats = companies.load(_company_request(silver, warehouse, exports))
    date_stats = dates.load(_date_request(silver, warehouse, exports))
    article_stats = articles.load(_article_request(silver, warehouse, exports, dlq))
    arr_stats = arr.load(_arr_request(warehouse, exports, dlq))
    embedding_stats = embeddings.load(
        _embedding_request(silver, warehouse, exports, dlq)
    )
    export_stats = ai_export.export(_export_request(warehouse, exports))

    for stats in (
        company_stats,
        date_stats,
        article_stats,
        arr_stats,
        embedding_stats,
        export_stats,
    ):
        assert not hasattr(stats, "records")

    assert company_stats.company_count == 4
    assert date_stats.date_count == 9
    assert article_stats.article_count == 10
    assert article_stats.matched_count == 8
    assert article_stats.ambiguous_count == 1
    assert article_stats.unmatched_count == 1
    assert article_stats.invalid_or_missing_arr_count == 1
    assert arr_stats.observation_count == 9
    assert arr_stats.latest_count == 2
    assert embedding_stats.generated_count == 10
    assert embedding_stats.reused_count == 0
    assert embedding_stats.invalid_count == 0
    assert article_stats.dead_letter_count == 2
    assert arr_stats.dead_letter_count == 1
    assert embedding_stats.dead_letter_count == 0
    assert not hasattr(article_stats, "records")
    assert export_stats.row_count == 3
    assert export_stats.excluded_by_arr_count == 1

    _assert_tables(warehouse)
    _assert_ai_csv(exports / "ai_articles_enriched.csv")

    companies.load(_company_request(silver, warehouse, exports))
    dates.load(_date_request(silver, warehouse, exports))
    articles.load(_article_request(silver, warehouse, exports, dlq))
    arr.load(_arr_request(warehouse, exports, dlq))
    reused = embeddings.load(_embedding_request(silver, warehouse, exports, dlq))
    assert _count(warehouse, "dim_company") == 4
    assert _count(warehouse, "dim_date") == 9
    assert _count(warehouse, "dim_article") == 10
    assert _count(warehouse, "fact_arr_observation") == 9
    assert _count(warehouse, "article_embeddings") == 10
    assert reused.generated_count == 0
    assert reused.reused_count == 10
    later = datetime(2026, 12, 7, 8, 0, tzinfo=UTC)
    kept = PandasEmbeddingGold(clock=lambda: later, embedder=FixedEmbedder()).load(
        _embedding_request(silver, warehouse, exports, dlq)
    )
    assert kept.generated_count == 0
    assert kept.reused_count == 10
    generated = _frame(
        warehouse,
        "SELECT MIN(generated_at) AS earliest, MAX(generated_at) AS latest "
        "FROM article_embeddings",
    )
    assert _utc(generated.iloc[0]["earliest"]) == FIXED_TIME
    assert _utc(generated.iloc[0]["latest"]) == FIXED_TIME
    unresolved = pd.read_csv(dlq / "exports" / "unresolved_company_names.csv")
    assert set(unresolved["article_id"]) == {"A6", "A10"}
    assert set(unresolved["reason_code"]) == {"AMBIGUOUS", "UNMATCHED"}
    letters = _frame(
        dlq / "dead_letters.duckdb",
        "SELECT phase, dataset, reason_code, entity_id, payload FROM dead_letters",
    )
    assert set(letters["phase"]) == {"gold"}
    missing = letters.loc[letters["reason_code"] == "MISSING_ARR"].iloc[0]
    assert missing["dataset"] == "fact_arr_observation"
    assert missing["entity_id"] == "A7"
    assert '"revenue_parse_status":"MISSING"' in missing["payload"]


def test_invalid_embeddings_are_counted_and_omitted(tmp_path: Path) -> None:
    silver = tmp_path / "silver.duckdb"
    _store(
        silver,
        "articles",
        pd.DataFrame(
            [
                {
                    "article_id": "A1",
                    "title": "Only",
                    "summary": "Row",
                    "company_name": "OpenAI",
                    "published_date": date(2023, 1, 1),
                    "category": "AI_ML",
                    "original_category": "AI",
                    "original_revenue": "$1M",
                    "arr_usd": 1_000_000,
                    "revenue_currency": "USD",
                    "conversion_rate": 1,
                    "revenue_parse_status": "VALID",
                    "url": "http://a",
                    "source_file": "tech_news.csv",
                    "source_checksum": "abc",
                    "pipeline_id": "bronze",
                }
            ]
        ),
    )
    _store(silver, "companies", _companies())
    warehouse = tmp_path / "warehouse.duckdb"
    exports = tmp_path / "exports"
    PandasCompanyGold(clock=lambda: FIXED_TIME).load(
        _company_request(silver, warehouse, exports)
    )
    dlq = tmp_path / "dlq"
    stats = PandasEmbeddingGold(
        clock=lambda: FIXED_TIME, embedder=InvalidEmbedder()
    ).load(_embedding_request(silver, warehouse, exports, dlq))
    assert stats.invalid_count == 1
    assert stats.generated_count == 0
    assert stats.dead_letter_count == 1
    assert _count(warehouse, "article_embeddings") == 0
    letters = _frame(
        dlq / "dead_letters.duckdb",
        "SELECT reason_code, entity_id, payload FROM dead_letters",
    )
    assert letters.iloc[0]["reason_code"] == "INVALID_EMBEDDING"
    assert letters.iloc[0]["entity_id"] == "A1"
    assert '"article_id":"A1"' in letters.iloc[0]["payload"]
    cleared = PandasEmbeddingGold(
        clock=lambda: FIXED_TIME, embedder=FixedEmbedder()
    ).load(_embedding_request(silver, warehouse, exports, dlq))
    assert cleared.invalid_count == 0
    assert cleared.dead_letter_count == 0
    assert _count(warehouse, "article_embeddings") == 1


def _assert_tables(warehouse: Path) -> None:
    articles = _frame(
        warehouse, "SELECT article_id, revenue_parse_status, arr_usd FROM dim_article"
    )
    assert (
        "publication_year"
        not in _frame(warehouse, "SELECT * FROM dim_article LIMIT 0").columns
    )
    march = _frame(
        warehouse,
        "SELECT year, quarter, month FROM dim_date WHERE date_day = DATE '2023-03-15'",
    )
    assert int(march.iloc[0]["year"]) == 2023
    assert int(march.iloc[0]["quarter"]) == 1
    assert int(march.iloc[0]["month"]) == 3
    assert set(articles["article_id"]) >= {"A7"}
    missing = articles.loc[articles["article_id"] == "A7"].iloc[0]
    assert missing["revenue_parse_status"] == "MISSING"
    assert pd.isna(missing["arr_usd"])

    facts = _frame(
        warehouse,
        "SELECT article_id, arr_usd, company_id FROM fact_arr_observation",
    )
    assert "A7" not in set(facts["article_id"])
    openai = company_id_for("OpenAI")
    latest = _frame(
        warehouse,
        "SELECT article_id, arr_usd FROM latest_company_arr WHERE company_id = ?",
        [openai],
    )
    assert latest.iloc[0]["article_id"] == "A5"
    assert int(latest.iloc[0]["arr_usd"]) == 80_000_000

    quarterly = _frame(
        warehouse,
        """
        SELECT arr_usd
        FROM quarterly_company_arr
        WHERE company_id = ?
          AND year = 2023
          AND quarter = 1
        """,
        [openai],
    )
    assert len(quarterly) == 1
    assert int(quarterly.iloc[0]["arr_usd"]) == 10_000_000


def _assert_ai_csv(path: Path) -> None:
    exported = pd.read_csv(path)
    assert tuple(exported.columns) == AI_EXPORT_COLUMNS
    assert set(exported["article_id"]) == {"A1", "A2", "A10"}
    assert 50_000_000 not in set(exported["arr_usd"])
    shared = exported.loc[exported["article_id"] == "A10"].iloc[0]
    assert shared["company_name"] == "Shared Alias"
    assert pd.isna(shared["industry"])
    assert str(shared["embedding"]).startswith("[")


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


def _arr_request(warehouse: Path, exports: Path, dlq: Path) -> ArrGoldRequest:
    return ArrGoldRequest(
        warehouse_path=warehouse,
        fact_export_path=exports / "fact_arr_observation.csv",
        latest_export_path=exports / "latest_arr.csv",
        quarterly_export_path=exports / "quarterly_arr.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
        dead_letter_path=dlq / "dead_letters.duckdb",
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


def _utc(value: object) -> datetime:
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    return stamp.to_pydatetime()


def _export_request(warehouse: Path, exports: Path) -> AiArticleExportRequest:
    return AiArticleExportRequest(
        warehouse_path=warehouse,
        export_path=exports / "ai_articles_enriched.csv",
        batch_id="gold-batch",
        pipeline_id="gold-pipeline",
        execution_date=EXECUTION_DATE,
    )


def _write_silver(tmp_path: Path) -> Path:
    database = tmp_path / "silver.duckdb"
    _store(database, "companies", _companies())
    _store(database, "articles", _articles())
    return database


def _companies() -> pd.DataFrame:
    rows = [
        ("OpenAI", "FINTECH", 2015, "San Francisco", 5000, False, None, None),
        ("MLCo", "AI_ML", 2010, "New York", 20000, True, "MLCO", None),
        ("Alpha", "CLOUD", 2000, "Austin", 40000, False, None, '["Shared Alias"]'),
        ("Beta", "CLOUD", 2001, "Boston", 100, False, None, '["Shared Alias"]'),
    ]
    return pd.DataFrame(
        [
            {
                "company_id": company_id_for(name),
                "company_name": name,
                "industry": industry,
                "founded_year": founded,
                "headquarters": headquarters,
                "employee_count": employees,
                "is_public": is_public,
                "stock_ticker": ticker,
                "aliases": aliases,
            }
            for name, industry, founded, headquarters, employees, is_public, ticker, aliases in rows
        ]
    )


def _articles() -> pd.DataFrame:
    rows = [
        ("A1", "OpenAI", "AI_ML", date(2023, 6, 1), 60_000_000, "VALID"),
        ("A2", "MLCo", "FINTECH", date(2022, 1, 1), 50_000_001, "VALID"),
        ("A3", "OpenAI", "AI_ML", date(2024, 12, 31), 50_000_000, "VALID"),
        ("A4", "OpenAI", "AI_ML", date(2021, 12, 31), 80_000_000, "VALID"),
        ("A5", "OpenAI", "AI_ML", date(2025, 1, 1), 80_000_000, "VALID"),
        ("A6", "Nope Inc", "FINTECH", date(2023, 1, 1), 90_000_000, "VALID"),
        ("A7", "OpenAI", "AI_ML", date(2023, 2, 1), None, "MISSING"),
        ("A8", "OpenAI", "FINTECH", date(2023, 1, 1), 200_000_000, "VALID"),
        ("A9", "OpenAI", "FINTECH", date(2023, 3, 15), 10_000_000, "VALID"),
        ("A10", "Shared Alias", "AI_ML", date(2023, 4, 1), 70_000_000, "VALID"),
    ]
    return pd.DataFrame(
        [
            {
                "article_id": article_id,
                "title": article_id,
                "company_name": company,
                "published_date": published,
                "category": category,
                "original_category": category,
                "summary": f"Summary {article_id}",
                "url": f"http://{article_id}",
                "original_revenue": "reported",
                "arr_usd": arr,
                "revenue_currency": "USD",
                "conversion_rate": 1,
                "revenue_parse_status": status,
                "source_file": "tech_news.csv",
                "source_checksum": "abc",
                "pipeline_id": "bronze",
            }
            for article_id, company, category, published, arr, status in rows
        ]
    )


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


def _frame(
    database: Path, sql: str, parameters: list[object] | None = None
) -> pd.DataFrame:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return connection.execute(sql, parameters or []).fetchdf()
    finally:
        connection.close()


def _count(database: Path, table: str) -> int:
    statements = {
        "dim_company": "SELECT COUNT(*) AS n FROM dim_company",
        "dim_date": "SELECT COUNT(*) AS n FROM dim_date",
        "dim_article": "SELECT COUNT(*) AS n FROM dim_article",
        "fact_arr_observation": "SELECT COUNT(*) AS n FROM fact_arr_observation",
        "article_embeddings": "SELECT COUNT(*) AS n FROM article_embeddings",
    }
    frame = _frame(database, statements[table])
    return int(frame.iloc[0]["n"])
