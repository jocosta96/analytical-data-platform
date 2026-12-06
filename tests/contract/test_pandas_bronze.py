import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from analytical_data_platform.contracts.ingest import IngestRequest
from analytical_data_platform.engines.pandas_bronze import PandasBronzeIngest
from analytical_data_platform.errors import SourceStructureError

FIXED_TIME = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)
ARTICLE_HEADER = (
    "article_id,title,company_name,published_date,category,"
    "revenue,summary,url,author,word_count"
)


def _engine() -> PandasBronzeIngest:
    return PandasBronzeIngest(clock=lambda: FIXED_TIME)


def _request(source: Path, dataset: str, bronze: Path) -> IngestRequest:
    return IngestRequest(
        source=source,
        dataset_name=dataset,
        bronze_path=bronze,
        rejects_path=bronze.with_name(f"{dataset}_rejects.parquet"),
        batch_id="batch-001",
        pipeline_id="pipeline-001",
        execution_date=date(2026, 12, 5),
    )


def _write(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    return path


def test_ingest_csv_preserves_text_and_writes_lineage(tmp_path: Path) -> None:
    source = _write(
        tmp_path / "tech_news.csv",
        ARTICLE_HEADER + "\n"
        "ART0001,Title,Scale AI,21 Feb 2020,Financial Technology,,Summary,http://x,Ann,2569.0\n"
        'ART0002,Growth,Confluent,2023-12-13,Artificial Intelligence,"$980.0M",Summary,http://y,Sam,1994.0\n',
    )
    before = source.read_bytes()
    bronze = tmp_path / "articles.parquet"

    stats = _engine().ingest(_request(source, "articles", bronze))

    assert source.read_bytes() == before
    assert stats.record_count == 2
    assert stats.reject_count == 0
    assert stats.rejects_path is None
    assert stats.source_checksum == hashlib.sha256(before).hexdigest()
    assert stats.ingested_at == FIXED_TIME
    table = pq.read_table(bronze)
    assert table.column("revenue").to_pylist() == ["", "$980.0M"]
    assert table.column("published_date").to_pylist()[0] == "21 Feb 2020"
    assert table.column("word_count").to_pylist()[0] == "2569.0"
    assert table.column("batch_id").to_pylist() == ["batch-001", "batch-001"]
    assert table.column("pipeline_id").to_pylist() == ["pipeline-001", "pipeline-001"]
    assert table.column("execution_date").to_pylist() == [
        date(2026, 12, 5),
        date(2026, 12, 5),
    ]
    assert table.column("source_path").to_pylist() == [
        str(source.resolve()),
        str(source.resolve()),
    ]
    modified = datetime.fromtimestamp(source.stat().st_mtime, tz=UTC)
    assert table.column("source_modified_at").to_pylist()[0] == modified
    assert table.column("source_checksum").to_pylist()[0] == stats.source_checksum
    assert not hasattr(stats, "records")
    assert pq.read_schema(bronze).metadata is None


def test_ingest_csv_keeps_extra_columns(tmp_path: Path) -> None:
    source = _write(
        tmp_path / "tech_news.csv",
        ARTICLE_HEADER
        + ",notes\nART0001,Title,Company,2024-01-01,AI,,Summary,http://x,Ann,10,keep\n",
    )
    bronze = tmp_path / "articles.parquet"

    _engine().ingest(_request(source, "articles", bronze))

    table = pq.read_table(bronze)
    assert table.column("notes").to_pylist() == ["keep"]


def test_ingest_csv_writes_malformed_row_to_reject_file(tmp_path: Path) -> None:
    source = _write(
        tmp_path / "tech_news.csv",
        ARTICLE_HEADER + "\n,Title,Company,2024-01-01,AI,,Summary,http://x,Ann,10\n"
        "ART0002,Title,Company,2024-01-02,AI,,Summary,http://x,Ann,10\n",
    )
    bronze = tmp_path / "articles.parquet"

    stats = _engine().ingest(_request(source, "articles", bronze))

    assert stats.record_count == 1
    assert stats.reject_count == 1
    assert stats.rejects_path is not None
    assert pq.read_table(bronze).column("article_id").to_pylist() == ["ART0002"]
    rejects = pq.read_table(stats.rejects_path)
    assert rejects.column("record_index").to_pylist() == [2]
    assert "article_id" in rejects.column("reason").to_pylist()[0]
    assert rejects.column("batch_id").to_pylist() == ["batch-001"]


def test_ingest_csv_fails_when_required_column_is_missing(tmp_path: Path) -> None:
    source = _write(tmp_path / "tech_news.csv", "article_id,title\nART0001,Title\n")
    bronze = tmp_path / "articles.parquet"

    with pytest.raises(SourceStructureError, match="missing required columns"):
        _engine().ingest(_request(source, "articles", bronze))

    assert not bronze.exists()
    assert not bronze.with_name("articles_rejects.parquet").exists()


def test_ingest_json_preserves_nested_types(tmp_path: Path) -> None:
    payload = {
        "OpenAI": {
            "founded_year": 2006,
            "headquarters": "Austin, TX",
            "employee_count": 12793,
            "industry": "Data Analytics",
            "is_public": False,
            "stock_ticker": None,
        }
    }
    source = _write(tmp_path / "company_metadata.json", json.dumps(payload))
    before = source.read_bytes()
    bronze = tmp_path / "companies.parquet"

    stats = _engine().ingest(_request(source, "companies", bronze))

    assert source.read_bytes() == before
    assert stats.source_checksum == hashlib.sha256(before).hexdigest()
    table = pq.read_table(bronze)
    assert table.column("company_name").to_pylist() == ["OpenAI"]
    assert table.column("founded_year").to_pylist() == [2006]
    assert table.column("is_public").to_pylist() == [False]
    assert table.column("stock_ticker").to_pylist() == [None]


def test_ingest_json_rejects_malformed_company(tmp_path: Path) -> None:
    payload = {
        "OpenAI": {
            "founded_year": 2006,
            "headquarters": "Austin, TX",
            "employee_count": 10,
            "industry": "AI/ML",
            "is_public": False,
            "stock_ticker": "OPEN",
        },
        "Broken": {"founded_year": "2006"},
    }
    source = _write(tmp_path / "company_metadata.json", json.dumps(payload))
    bronze = tmp_path / "companies.parquet"

    stats = _engine().ingest(_request(source, "companies", bronze))

    assert stats.record_count == 1
    assert stats.reject_count == 1
    assert pq.read_table(bronze).column("company_name").to_pylist() == ["OpenAI"]
    reason = pq.read_table(stats.rejects_path).column("reason").to_pylist()[0]
    assert reason.startswith("Record is missing required fields")


def test_ingest_json_fails_for_array_and_writes_nothing(tmp_path: Path) -> None:
    source = _write(tmp_path / "company_metadata.json", "[]")
    bronze = tmp_path / "companies.parquet"

    with pytest.raises(SourceStructureError, match="object keyed by name"):
        _engine().ingest(_request(source, "companies", bronze))

    assert not bronze.exists()


def test_ingest_conversion_rates_json_writes_pairs(tmp_path: Path) -> None:
    payload = {
        "USD_USD": {"dividend": 1.0, "divisor": 1.0},
        "EUR_USD": {"dividend": 1.10, "divisor": 1.0},
        "GBP_USD": {"dividend": 1.27, "divisor": 1.0},
        "JPY_USD": {"dividend": 1.0, "divisor": 150.0},
    }
    source = _write(tmp_path / "conversion_rates.json", json.dumps(payload))
    bronze = tmp_path / "conversion_rates.parquet"

    stats = _engine().ingest(_request(source, "conversion_rates", bronze))

    assert stats.record_count == 4
    table = pq.read_table(bronze)
    pairs = table.column("rate_pair").to_pylist()
    assert set(pairs) == {"USD_USD", "EUR_USD", "GBP_USD", "JPY_USD"}
    assert table.column("dividend").to_pylist()[1] == 1.1


def test_ingest_empty_json_object_writes_empty_bronze(tmp_path: Path) -> None:
    source = _write(tmp_path / "company_metadata.json", "{}")
    bronze = tmp_path / "companies.parquet"

    stats = _engine().ingest(_request(source, "companies", bronze))

    assert stats.record_count == 0
    assert stats.reject_count == 0
    assert stats.rejects_path is None
    assert pq.read_table(bronze).num_rows == 0
    assert "company_name" in pq.read_table(bronze).column_names


def test_ingest_overwrites_bronze_for_the_same_batch(tmp_path: Path) -> None:
    source = _write(
        tmp_path / "tech_news.csv",
        ARTICLE_HEADER
        + "\nART0001,Title,Company,2024-01-01,AI,,Summary,http://x,Ann,10\n",
    )
    bronze = tmp_path / "articles.parquet"
    request = _request(source, "articles", bronze)
    engine = _engine()

    first = engine.ingest(request)
    second = engine.ingest(request)

    assert first.record_count == second.record_count == 1
    assert pq.read_table(bronze).num_rows == 1


def test_ingest_fails_when_file_is_missing(tmp_path: Path) -> None:
    missing = tmp_path / "tech_news.csv"
    bronze = tmp_path / "articles.parquet"

    with pytest.raises(SourceStructureError, match="does not exist"):
        _engine().ingest(_request(missing, "articles", bronze))


def test_ingest_fails_when_extension_does_not_match_dataset(tmp_path: Path) -> None:
    source = _write(tmp_path / "tech_news.json", "{}")

    with pytest.raises(SourceStructureError, match="Expected a .csv file"):
        _engine().ingest(_request(source, "articles", tmp_path / "articles.parquet"))
