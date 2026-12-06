import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq

from analytical_data_platform.contracts.ingest import IngestRequest
from analytical_data_platform.engines.pandas_bronze import PandasBronzeIngest

FIXED_TIME = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)
ARTICLE_HEADER = (
    "article_id,title,company_name,published_date,category,"
    "revenue,summary,url,author,word_count"
)


def _write(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    return path


def test_ingest_both_sources_to_bronze(tmp_path: Path) -> None:
    articles = _write(
        tmp_path / "tech_news.csv",
        ARTICLE_HEADER + "\n"
        "ART0001,Title,Scale AI,21 Feb 2020,Financial Technology,,Summary,http://x,Ann,2569.0\n"
        'ART0002,Growth,Confluent,2023-12-13,Artificial Intelligence,"£244,094,488",Summary,http://y,Sam,1994.0\n',
    )
    companies = _write(
        tmp_path / "company_metadata.json",
        json.dumps(
            {
                "OpenAI": {
                    "founded_year": 2006,
                    "headquarters": "Austin, TX",
                    "employee_count": 12793,
                    "industry": "Data Analytics",
                    "is_public": False,
                    "stock_ticker": "OPEN",
                },
                "Anthropic": {
                    "founded_year": 2021,
                    "headquarters": "San Francisco, CA",
                    "employee_count": 900,
                    "industry": "AI/ML",
                    "is_public": False,
                    "stock_ticker": None,
                },
            }
        ),
    )
    article_bytes = articles.read_bytes()
    company_bytes = companies.read_bytes()
    bronze = tmp_path / "bronze"
    engine = PandasBronzeIngest(clock=lambda: FIXED_TIME)
    articles_stats = engine.ingest(
        IngestRequest(
            source=articles,
            dataset_name="articles",
            bronze_path=bronze / "articles.parquet",
            rejects_path=bronze / "articles_rejects.parquet",
            batch_id="batch-real",
            pipeline_id="batch-real",
            execution_date=date(2026, 12, 5),
        )
    )
    companies_stats = engine.ingest(
        IngestRequest(
            source=companies,
            dataset_name="companies",
            bronze_path=bronze / "companies.parquet",
            rejects_path=bronze / "companies_rejects.parquet",
            batch_id="batch-real",
            pipeline_id="batch-real",
            execution_date=date(2026, 12, 5),
        )
    )

    assert articles.read_bytes() == article_bytes
    assert companies.read_bytes() == company_bytes
    assert articles_stats.record_count == 2
    assert articles_stats.reject_count == 0
    assert articles_stats.rejects_path is None
    assert articles_stats.source_checksum == hashlib.sha256(article_bytes).hexdigest()
    assert companies_stats.record_count == 2
    assert companies_stats.reject_count == 0
    assert companies_stats.source_checksum == hashlib.sha256(company_bytes).hexdigest()
    assert articles_stats.batch_id == companies_stats.batch_id == "batch-real"
    assert not hasattr(articles_stats, "records")
    assert pq.read_schema(articles_stats.bronze_path).metadata is None

    articles_table = pq.read_table(articles_stats.bronze_path)
    assert articles_table.column("article_id").to_pylist()[0] == "ART0001"
    assert articles_table.column("revenue").to_pylist()[0] == ""
    assert articles_table.column("revenue").to_pylist()[1] == "£244,094,488"
    assert articles_table.column("batch_id").to_pylist()[0] == "batch-real"
    assert articles_table.column("pipeline_id").to_pylist()[0] == "batch-real"
    assert articles_table.column("execution_date").to_pylist()[0] == date(2026, 12, 5)
    assert articles_table.column("source_path").to_pylist()[0] == str(
        articles.resolve()
    )
    modified = datetime.fromtimestamp(articles.stat().st_mtime, tz=UTC)
    assert articles_table.column("source_modified_at").to_pylist()[0] == modified

    companies_table = pq.read_table(companies_stats.bronze_path)
    rows = companies_table.to_pylist()
    openai = next(row for row in rows if row["company_name"] == "OpenAI")
    anthropic = next(row for row in rows if row["company_name"] == "Anthropic")
    assert openai["founded_year"] == 2006
    assert openai["is_public"] is False
    assert openai["stock_ticker"] == "OPEN"
    assert anthropic["stock_ticker"] is None
