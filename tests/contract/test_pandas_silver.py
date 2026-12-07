import logging
import math
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from analytical_data_platform.contracts.silver import (
    ArticleSilverRequest,
    CompanySilverRequest,
)
from analytical_data_platform.engines.pandas_silver import (
    PandasArticleSilver,
    PandasCompanySilver,
)
from analytical_data_platform.errors import SilverInputError
from analytical_data_platform.rules.companies import company_id_for

FIXED_TIME = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)


def _engine() -> PandasArticleSilver:
    return PandasArticleSilver(clock=lambda: FIXED_TIME)


def _company_engine() -> PandasCompanySilver:
    return PandasCompanySilver(clock=lambda: FIXED_TIME)


def _request(
    articles: Path,
    database: Path,
    conversion_rates: Path,
    *,
    show_frames: bool = False,
    execution_date: date = date(2026, 12, 5),
) -> ArticleSilverRequest:
    return ArticleSilverRequest(
        articles_bronze_path=articles,
        conversion_rates_bronze_path=conversion_rates,
        database_path=database,
        batch_id="silver-batch",
        pipeline_id="silver-pipeline",
        execution_date=execution_date,
        show_frames=show_frames,
    )


def _lineage(source_file: str) -> dict[str, object]:
    return {
        "source_file": source_file,
        "source_path": f"/data/{source_file}",
        "source_checksum": "abc",
        "source_modified_at": datetime(2026, 12, 5, 1, tzinfo=UTC),
        "ingested_at": datetime(2026, 12, 5, 2, tzinfo=UTC),
        "execution_date": date(2026, 12, 5),
        "pipeline_id": "bronze-run",
        "batch_id": "bronze-run",
    }


def _write_inputs(tmp_path: Path) -> tuple[Path, Path, Path]:
    import pandas as pd

    articles = pd.DataFrame(
        [
            {
                "article_id": "A1",
                "title": "Euro growth",
                "company_name": "OpenAI",
                "published_date": "2024-03-15",
                "category": "Artificial Intelligence",
                "revenue": "€2.1B",
                "summary": "Summary",
                "url": "http://a",
                "author": "Ann",
                "word_count": "10",
            },
            {
                "article_id": "A2",
                "title": "Range",
                "company_name": "PayCo",
                "published_date": "03/15/2024",
                "category": "Fintech",
                "revenue": "$10M-$20M",
                "summary": "Summary",
                "url": "http://b",
                "author": "Ben",
                "word_count": "11",
            },
            {
                "article_id": "A3",
                "title": "FRAME_PREVIEW_TOKEN",
                "company_name": "Open AI",
                "published_date": "15/03/2024",
                "category": "Machine Learning",
                "revenue": "¥150B",
                "summary": "Summary",
                "url": "http://c",
                "author": "Cara",
                "word_count": "12",
            },
            {
                "article_id": "A4",
                "title": "Missing money",
                "company_name": "OpenAI",
                "published_date": "04/05/2024",
                "category": "News",
                "revenue": "",
                "summary": "Summary",
                "url": "http://d",
                "author": "Dan",
                "word_count": "13",
            },
            {
                "article_id": "A5",
                "title": "Unknown",
                "company_name": "Nope Inc",
                "published_date": "2024-06-01",
                "category": "Space Mining",
                "revenue": "not a revenue",
                "summary": "Summary",
                "url": "http://e",
                "author": "Eve",
                "word_count": "14",
            },
            {
                "article_id": "A6",
                "title": "Sterling",
                "company_name": "Mega Corp",
                "published_date": "2023-01-01",
                "category": "Cybersecurity",
                "revenue": "£1B",
                "summary": "Summary",
                "url": "http://f",
                "author": "Fay",
                "word_count": "15",
            },
            {
                "article_id": "A7",
                "title": "Plain dollars",
                "company_name": "OpenAI",
                "published_date": "2022-08-01",
                "category": "AI",
                "revenue": "$5.2B",
                "summary": "Summary",
                "url": "http://g",
                "author": "Gus",
                "word_count": "16",
            },
            {
                "article_id": "A8",
                "title": "Undisclosed",
                "company_name": "PayCo",
                "published_date": "",
                "category": "Financial Technology",
                "revenue": "undisclosed",
                "summary": "Summary",
                "url": "http://h",
                "author": "Hua",
                "word_count": "17",
            },
        ]
    )
    articles = articles.assign(**_lineage("tech_news.csv"))
    companies = pd.DataFrame(
        [
            {
                "company_name": "OpenAI",
                "founded_year": 2015,
                "headquarters": "San Francisco",
                "employee_count": 3500,
                "industry": "AI/ML",
                "is_public": False,
                "stock_ticker": None,
                "aliases": '["Open AI"]',
            },
            {
                "company_name": "PayCo",
                "founded_year": 2000,
                "headquarters": "London",
                "employee_count": 12000,
                "industry": "Financial Technology",
                "is_public": True,
                "stock_ticker": "PAY",
                "aliases": None,
            },
            {
                "company_name": "Mega Corp",
                "founded_year": 1980,
                "headquarters": "Austin",
                "employee_count": 40000,
                "industry": "Cybersecurity",
                "is_public": True,
                "stock_ticker": "MEGA",
                "aliases": None,
            },
        ]
    )
    companies = companies.assign(**_lineage("company_metadata.json"))
    rates = pd.DataFrame(
        [
            {"rate_pair": "USD_USD", "dividend": 1.0, "divisor": 1.0},
            {"rate_pair": "EUR_USD", "dividend": 1.10, "divisor": 1.0},
            {"rate_pair": "GBP_USD", "dividend": 1.27, "divisor": 1.0},
            {"rate_pair": "JPY_USD", "dividend": 1.0, "divisor": 150.0},
        ]
    )
    rates = rates.assign(**_lineage("conversion_rates.json"))
    articles_path = tmp_path / "articles.parquet"
    companies_path = tmp_path / "companies.parquet"
    rates_path = tmp_path / "conversion_rates.parquet"
    articles.to_parquet(articles_path, index=False)
    companies.to_parquet(companies_path, index=False)
    rates.to_parquet(rates_path, index=False)
    return articles_path, companies_path, rates_path


def _read_table(database: Path, table: str):
    statements = {
        "articles": "SELECT * FROM articles",
        "companies": "SELECT * FROM companies",
        "unmatched_companies": "SELECT * FROM unmatched_companies",
        "ambiguous_company_matches": "SELECT * FROM ambiguous_company_matches",
    }
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return connection.sql(statements[table]).to_arrow_table()
    finally:
        connection.close()


def _tables(database: Path) -> set[str]:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        rows = connection.execute("SHOW TABLES").fetchall()
    finally:
        connection.close()
    return {row[0] for row in rows}


def _by_id(table: object, article_id: str) -> dict[str, object]:
    frame = table.to_pandas()  # type: ignore[attr-defined]
    row = frame.loc[frame["article_id"] == article_id].iloc[0]
    return {key: _none_if_missing(value) for key, value in row.to_dict().items()}


def _none_if_missing(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def test_silver_normalizes_revenue_dates_categories_and_enrichment(
    tmp_path: Path,
) -> None:
    articles, companies, rates = _write_inputs(tmp_path)
    database = tmp_path / "articles.duckdb"

    stats = _engine().transform(_request(articles, database, rates))

    assert stats.article_count == 8
    assert stats.database_path == database
    assert "companies" not in _tables(database)
    assert "unmatched_companies" not in _tables(database)
    assert stats.missing_revenue_count == 1
    assert stats.invalid_revenue_count == 1
    assert stats.undisclosed_revenue_count == 1
    assert stats.invalid_date_count == 0
    assert not hasattr(stats, "records")

    table = _read_table(database, "articles")
    euro = _by_id(table, "A1")
    assert euro["arr_usd"] == 2_310_000_000
    assert euro["original_revenue"] == "€2.1B"
    assert euro["revenue_currency"] == "EUR"
    assert euro["published_date"] == date(2024, 3, 15)
    assert "publication_quarter" not in euro
    assert euro["category"] == "AI_ML"
    assert euro["original_category"] == "Artificial Intelligence"
    assert euro["company_name"] == "OpenAI"
    assert "company_id" not in euro
    assert euro["is_ai_related"] is True
    assert euro["pipeline_id"] == "bronze-run"
    assert euro["transform_pipeline_id"] == "silver-pipeline"
    assert euro["source_checksum"] == "abc"

    ranged = _by_id(table, "A2")
    assert ranged["arr_usd"] == 15_000_000
    assert ranged["category"] == "FINTECH"
    assert ranged["company_name"] == "PayCo"
    assert ranged["is_ai_related"] is False

    alias = _by_id(table, "A3")
    assert alias["arr_usd"] == 1_000_000_000
    assert alias["company_name"] == "Open AI"
    assert alias["published_date"] == date(2024, 3, 15)

    missing = _by_id(table, "A4")
    assert missing["arr_usd"] is None
    assert missing["revenue_parse_status"] == "MISSING"
    assert missing["date_parse_status"] == "VALID"
    assert missing["published_date"] == date(2024, 5, 4)
    assert missing["original_published_date"] == "04/05/2024"
    assert missing["company_name"] == "OpenAI"
    assert missing["is_ai_related"] is False
    assert missing["article_id"] == "A4"

    unknown = _by_id(table, "A5")
    assert unknown["revenue_parse_status"] == "INVALID_FORMAT"
    assert unknown["arr_usd"] is None
    assert unknown["category"] is None
    assert unknown["category_status"] == "UNMAPPED"
    assert unknown["original_category"] == "Space Mining"
    assert unknown["company_name"] == "Nope Inc"
    assert unknown["is_ai_related"] is False

    sterling = _by_id(table, "A6")
    assert sterling["arr_usd"] == 1_270_000_000
    assert sterling["category"] == "CYBERSECURITY"

    dollars = _by_id(table, "A7")
    assert dollars["arr_usd"] == 5_200_000_000

    hidden = _by_id(table, "A8")
    assert hidden["revenue_parse_status"] == "UNDISCLOSED"
    assert hidden["arr_usd"] is None
    assert hidden["date_parse_status"] == "MISSING"

    alias_file = tmp_path / "company_aliases.csv"
    alias_file.write_text(
        "company_name,alias\nOpenAI,ChatGPT\n",
        encoding="utf-8",
    )
    company_stats = _company_engine().transform(
        CompanySilverRequest(
            companies_bronze_path=companies,
            aliases_path=alias_file,
            database_path=tmp_path / "companies.duckdb",
            batch_id="silver-batch",
            pipeline_id="silver-pipeline",
            execution_date=date(2026, 12, 5),
        )
    )
    assert company_stats.company_count == 3
    assert company_stats.database_path == tmp_path / "companies.duckdb"
    assert not hasattr(company_stats, "records")

    companies_table = _read_table(company_stats.database_path, "companies")
    names = companies_table.column("company_name").to_pylist()
    assert names == ["OpenAI", "PayCo", "Mega Corp"]
    assert companies_table.column("company_id").to_pylist()[0] == company_id_for(
        "OpenAI"
    )
    assert companies_table.column("original_industry").to_pylist()[0] == "AI/ML"
    sizes = dict(
        zip(
            companies_table.column("company_name").to_pylist(),
            companies_table.column("company_size_category").to_pylist(),
            strict=True,
        )
    )
    assert sizes == {"OpenAI": "Small", "PayCo": "Medium", "Mega Corp": "Large"}
    stored_aliases = dict(
        zip(
            companies_table.column("company_name").to_pylist(),
            companies_table.column("aliases").to_pylist(),
            strict=True,
        )
    )
    assert stored_aliases["OpenAI"] == '["ChatGPT"]'
    assert stored_aliases["PayCo"] is None


def test_show_frames_logs_dataframe_content_only_when_enabled(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    articles, _companies, rates = _write_inputs(tmp_path)

    with caplog.at_level(logging.INFO):
        _engine().transform(
            _request(
                articles,
                tmp_path / "quiet.duckdb",
                rates,
                show_frames=False,
            )
        )

    assert "FRAME_PREVIEW_TOKEN" not in caplog.text
    assert "silver transformation block revenue_normalization rows=" in caplog.text

    caplog.clear()
    with caplog.at_level(logging.INFO):
        stats = _engine().transform(
            _request(
                articles,
                tmp_path / "verbose.duckdb",
                rates,
                show_frames=True,
            )
        )

    assert stats.show_frames is True
    assert "FRAME_PREVIEW_TOKEN" in caplog.text
    assert "silver transformation block revenue_normalization rows=" in caplog.text
    assert "silver transformation block category_normalization rows=" in caplog.text
    assert "€2.1B" in caplog.text


def test_repeated_run_overwrites_silver_without_duplicating_rows(
    tmp_path: Path,
) -> None:
    articles, _companies, rates = _write_inputs(tmp_path)
    database = tmp_path / "articles.duckdb"
    request = _request(articles, database, rates)

    _engine().transform(request)
    _engine().transform(request)

    table = _read_table(database, "articles")
    assert table.num_rows == 8
    assert table.column("article_id").to_pylist().count("A1") == 1


def test_later_day_keeps_other_articles_and_replaces_the_same_id(
    tmp_path: Path,
) -> None:
    import pandas as pd

    articles, _companies, rates = _write_inputs(tmp_path)
    database = tmp_path / "articles.duckdb"
    _engine().transform(_request(articles, database, rates))

    later = pd.read_parquet(articles)
    later.loc[later["article_id"].eq("A1"), "revenue"] = "$5.2B"
    later = later.loc[~later["article_id"].eq("A2")]
    added = later.iloc[[0]].copy()
    added["article_id"] = "A9"
    added["revenue"] = "$1B"
    later = pd.concat([later, added], ignore_index=True)
    later["execution_date"] = date(2026, 12, 6)
    later_path = tmp_path / "later.parquet"
    later.to_parquet(later_path, index=False)

    _engine().transform(
        _request(
            later_path,
            database,
            rates,
            execution_date=date(2026, 12, 6),
        )
    )

    table = _read_table(database, "articles")
    ids = table.column("article_id").to_pylist()
    assert len(ids) == 9
    assert ids.count("A1") == 1
    assert "A2" in ids
    assert "A9" in ids
    assert _by_id(table, "A3")["company_name"] == "Open AI"
    assert _by_id(table, "A1")["original_revenue"] == "$5.2B"


def test_missing_bronze_column_writes_no_silver(tmp_path: Path) -> None:
    import pandas as pd

    articles, _companies, rates = _write_inputs(tmp_path)
    broken = pd.read_parquet(articles).drop(columns=["revenue"])
    broken_path = tmp_path / "broken.parquet"
    broken.to_parquet(broken_path, index=False)
    database = tmp_path / "articles.duckdb"

    with pytest.raises(SilverInputError, match="missing required columns"):
        _engine().transform(_request(broken_path, database, rates))

    assert not database.exists()


def test_article_silver_keeps_the_source_company_name(tmp_path: Path) -> None:
    articles, _companies, rates = _write_inputs(tmp_path)
    database = tmp_path / "articles.duckdb"

    _engine().transform(_request(articles, database, rates))

    table = _read_table(database, "articles")
    assert _by_id(table, "A5")["company_name"] == "Nope Inc"
    assert "company_id" not in table.column_names
    assert "ambiguous_company_matches" not in _tables(database)


def test_unknown_alias_company_fails_before_writing(tmp_path: Path) -> None:
    _articles, companies, _rates = _write_inputs(tmp_path)
    alias_file = tmp_path / "company_aliases.csv"
    alias_file.write_text(
        "company_name,alias\nNot A Company,AWS\n",
        encoding="utf-8",
    )
    database = tmp_path / "companies.duckdb"

    with pytest.raises(SilverInputError, match="not in the company batch"):
        _company_engine().transform(
            CompanySilverRequest(
                companies_bronze_path=companies,
                aliases_path=alias_file,
                database_path=database,
                batch_id="silver-batch",
                pipeline_id="silver-pipeline",
                execution_date=date(2026, 12, 5),
            )
        )

    assert not database.exists()
