import hashlib
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq

from analytical_data_platform.engines.pandas_bronze import PandasBronzeIngest
from analytical_data_platform.jobs.ingest_sources import IngestSources

ROOT = Path(__file__).resolve().parents[2]
ARTICLES = ROOT / "data/00_raw/flat_files/tech_news/2026/12/05/tech_news.csv"
COMPANIES = (
    ROOT / "data/00_raw/flat_files/company_metadata/2026/12/05/company_metadata.json"
)


def test_ingest_supplied_source_files(tmp_path: Path) -> None:
    article_bytes = ARTICLES.read_bytes()
    company_bytes = COMPANIES.read_bytes()
    job = IngestSources(PandasBronzeIngest())

    result = job.execute(
        ARTICLES,
        COMPANIES,
        tmp_path,
        pipeline_id="batch-real",
        execution_date=date(2026, 12, 5),
    )

    assert ARTICLES.read_bytes() == article_bytes
    assert COMPANIES.read_bytes() == company_bytes
    assert result.articles.record_count == 750
    assert result.articles.reject_count == 0
    assert result.articles.rejects_path is None
    assert result.articles.source_checksum == hashlib.sha256(article_bytes).hexdigest()
    assert result.companies.record_count == 21
    assert result.companies.reject_count == 0
    assert result.companies.source_checksum == hashlib.sha256(company_bytes).hexdigest()
    assert result.articles.batch_id == result.companies.batch_id == "batch-real"
    assert not hasattr(result, "records")

    articles = pq.read_table(result.articles.bronze_path)
    assert articles.column("article_id").to_pylist()[0] == "ART0001"
    assert articles.column("revenue").to_pylist()[0] == ""
    assert articles.column("revenue").to_pylist()[1] == "£244,094,488"
    assert articles.column("batch_id").to_pylist()[0] == "batch-real"
    assert articles.column("pipeline_id").to_pylist()[0] == "batch-real"
    assert articles.column("execution_date").to_pylist()[0] == date(2026, 12, 5)
    assert articles.column("source_path").to_pylist()[0] == str(ARTICLES.resolve())
    modified = datetime.fromtimestamp(ARTICLES.stat().st_mtime, tz=UTC)
    assert articles.column("source_modified_at").to_pylist()[0] == modified

    companies = pq.read_table(result.companies.bronze_path)
    rows = companies.to_pylist()
    openai = next(row for row in rows if row["company_name"] == "OpenAI")
    anthropic = next(row for row in rows if row["company_name"] == "Anthropic")
    assert openai["founded_year"] == 2006
    assert openai["is_public"] is False
    assert openai["stock_ticker"] == "OPEN"
    assert anthropic["stock_ticker"] is None
