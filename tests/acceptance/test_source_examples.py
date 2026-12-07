"""Run the real jobs on copied source rows and compare them to the oracle."""

import csv
import shutil
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from expected_examples import EXAMPLES, EXAMPLES_BY_ID

from analytical_data_platform.engines.pandas_gold_embeddings import PandasEmbeddingGold
from analytical_data_platform.jobs.bronze_articles import run_bronze_articles_ingest
from analytical_data_platform.jobs.bronze_companies import run_bronze_companies_ingest
from analytical_data_platform.jobs.bronze_conversion_rates import (
    run_bronze_conversion_rates_ingest,
)
from analytical_data_platform.jobs.gold_ai_articles import run_gold_ai_articles
from analytical_data_platform.jobs.gold_arr_observations import (
    run_gold_arr_observations,
)
from analytical_data_platform.jobs.gold_articles import run_gold_articles
from analytical_data_platform.jobs.gold_companies import run_gold_companies
from analytical_data_platform.jobs.gold_dates import run_gold_dates
from analytical_data_platform.jobs.gold_embeddings import run_gold_embeddings
from analytical_data_platform.jobs.gold_similar_articles import (
    run_gold_similar_articles,
)
from analytical_data_platform.jobs.partitions import (
    bronze_run_paths,
    company_aliases_path,
    dead_letter_database,
    gold_export,
    gold_warehouse,
    logical_date_from_ds,
    silver_database,
)
from analytical_data_platform.jobs.silver_articles import run_silver_articles
from analytical_data_platform.jobs.silver_companies import run_silver_companies
from analytical_data_platform.rules.embeddings import (
    EMBEDDING_DIMENSION,
    embedding_text,
)

EXECUTION_DATE = date(2026, 12, 5)
PIPELINE_ID = "acceptance-source-examples"
FIXTURES = Path(__file__).parent / "fixtures"
_RATE_QUANTUM = Decimal("0.0000000001")


@dataclass(frozen=True)
class AcceptanceRun:
    """Paths and bronze counts from the one module-scoped pipeline run."""

    data_root: Path
    article_record_count: int
    article_reject_count: int


class DistinctEmbedder:
    """One distinct 384-float vector per fixture text.

    A smaller extra component is closer to the shared first axis, so a later
    article id is more similar. The article itself is not a neighbor.
    """

    model_name = "acceptance-fixed"
    model_version = "acceptance-v1"

    def __init__(self) -> None:
        self._vectors = _vectors_by_text()

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [list(self._vectors[text]) for text in texts]


@pytest.fixture(scope="module")
def acceptance_run(tmp_path_factory: pytest.TempPathFactory) -> AcceptanceRun:
    data_root = tmp_path_factory.mktemp("source-examples")
    _install_fixtures(data_root)
    logical_date = logical_date_from_ds(EXECUTION_DATE.isoformat())
    run_bronze_conversion_rates_ingest(logical_date, PIPELINE_ID, data_root)
    articles = run_bronze_articles_ingest(logical_date, PIPELINE_ID, data_root)
    run_bronze_companies_ingest(logical_date, PIPELINE_ID, data_root)
    run_silver_companies(logical_date, PIPELINE_ID, data_root)
    run_silver_articles(logical_date, PIPELINE_ID, data_root)
    run_gold_companies(logical_date, PIPELINE_ID, data_root)
    run_gold_dates(logical_date, PIPELINE_ID, data_root)
    run_gold_articles(logical_date, PIPELINE_ID, data_root)
    run_gold_arr_observations(logical_date, PIPELINE_ID, data_root)
    run_gold_embeddings(
        logical_date,
        PIPELINE_ID,
        data_root,
        load=PandasEmbeddingGold(embedder=DistinctEmbedder()),
    )
    run_gold_similar_articles(logical_date, PIPELINE_ID, data_root)
    run_gold_ai_articles(logical_date, PIPELINE_ID, data_root)
    return AcceptanceRun(
        data_root=data_root,
        article_record_count=int(articles["record_count"]),
        article_reject_count=int(articles["reject_count"]),
    )


def test_bronze_keeps_source_text(acceptance_run: AcceptanceRun) -> None:
    paths = bronze_run_paths(acceptance_run.data_root, EXECUTION_DATE)
    stored = {
        row["article_id"]: row
        for row in pq.read_table(paths.articles_bronze).to_pylist()
    }

    assert acceptance_run.article_record_count == 8
    assert acceptance_run.article_reject_count == 0
    assert len(stored) == 8
    assert not paths.articles_rejects.exists()
    for example in EXAMPLES:
        row = stored[example.article_id]
        assert row["company_name"] == example.company_name
        assert row["published_date"] == example.published_date
        assert row["category"] == example.category
        assert row["revenue"] == example.revenue


def test_silver_matches_hand_written_values(acceptance_run: AcceptanceRun) -> None:
    rows = _rows_by_id(
        silver_database(acceptance_run.data_root),
        """
        SELECT
            article_id,
            arr_usd,
            revenue_parse_status,
            revenue_currency,
            conversion_rate,
            published_date,
            date_parse_status,
            category,
            original_revenue,
            company_name,
            is_ai_related
        FROM articles
        """,
    )

    assert set(rows) == set(EXAMPLES_BY_ID)
    for example in EXAMPLES:
        row = rows[example.article_id]
        assert _int_or_none(row["arr_usd"]) == example.arr_usd
        assert row["revenue_parse_status"] == example.revenue_status
        assert _text(row["revenue_currency"]) == example.currency
        assert _rate(row["conversion_rate"]) == example.conversion_rate
        assert _date(row["published_date"]) == example.parsed_date
        assert row["date_parse_status"] == example.date_status
        assert row["category"] == example.normalized_category
        assert row["original_revenue"] == example.revenue
        assert row["company_name"] == example.company_name
        assert bool(row["is_ai_related"]) is example.is_ai_related


def test_gold_article_match_age_and_size(acceptance_run: AcceptanceRun) -> None:
    rows = _rows_by_id(
        gold_warehouse(acceptance_run.data_root),
        """
        SELECT
            article_id,
            company_match_status,
            company_match_method,
            company_match_score,
            company_id,
            company_age,
            company_size_category,
            arr_usd,
            published_date
        FROM dim_article
        """,
    )

    assert set(rows) == set(EXAMPLES_BY_ID)
    for example in EXAMPLES:
        row = rows[example.article_id]
        assert row["company_match_status"] == example.match_status
        assert _text(row["company_match_method"]) == example.match_method
        assert row["company_match_score"] == pytest.approx(example.match_score)
        assert _text(row["company_id"]) == example.company_id
        assert _int_or_none(row["company_age"]) == example.company_age
        assert _text(row["company_size_category"]) == example.company_size
        assert _int_or_none(row["arr_usd"]) == example.arr_usd
        assert _date(row["published_date"]) == example.parsed_date


def test_facts_dead_letters_and_latest_arr(acceptance_run: AcceptanceRun) -> None:
    warehouse = gold_warehouse(acceptance_run.data_root)
    facts = _rows_by_id(
        warehouse,
        """
        SELECT article_id, company_id, observation_date, arr_usd, original_revenue
        FROM fact_arr_observation
        """,
    )
    letters = _query(
        dead_letter_database(acceptance_run.data_root),
        "SELECT dataset, entity_id, reason_code FROM dead_letters",
    )
    latest = _csv_rows(gold_export(acceptance_run.data_root, "latest_arr.csv"))
    expected_facts = {
        example.article_id: example for example in EXAMPLES if example.in_fact
    }

    assert set(facts) == set(expected_facts)
    for article_id, example in expected_facts.items():
        row = facts[article_id]
        assert _text(row["company_id"]) == example.company_id
        assert _date(row["observation_date"]) == example.parsed_date
        assert _int_or_none(row["arr_usd"]) == example.arr_usd
        assert row["original_revenue"] == example.revenue
    assert {
        (row["dataset"], row["entity_id"], row["reason_code"]) for row in letters
    } == _expected_letters()
    assert _latest_by_company(latest) == _expected_latest()


def test_similar_ranks_and_ai_export(acceptance_run: AcceptanceRun) -> None:
    ranked = _query(
        gold_warehouse(acceptance_run.data_root),
        """
        SELECT source_article_id, rank, recommended_article_id, similarity_score
        FROM top_similar_articles
        ORDER BY source_article_id, rank
        """,
    )
    exported = _csv_rows(
        gold_export(acceptance_run.data_root, "ai_articles_enriched.csv")
    )
    by_source: dict[str, list[dict[str, object]]] = {}
    for row in ranked:
        by_source.setdefault(str(row["source_article_id"]), []).append(row)

    assert set(by_source) == set(EXAMPLES_BY_ID)
    for article_id, neighbors in by_source.items():
        assert [int(row["rank"]) for row in neighbors] == [1, 2, 3]
        assert [
            str(row["recommended_article_id"]) for row in neighbors
        ] == _expected_neighbors(article_id)
        scores = [float(row["similarity_score"]) for row in neighbors]
        assert scores[0] > scores[1] > scores[2]
        assert article_id not in {str(row["recommended_article_id"]) for row in neighbors}

    exported_ids = {row["article_id"] for row in exported}
    assert exported_ids == {
        example.article_id for example in EXAMPLES if example.ai_export
    }
    assert "ART0001" not in exported_ids
    assert "ART0012" not in exported_ids
    assert "ART0545" not in exported_ids
    for row in exported:
        example = EXAMPLES_BY_ID[row["article_id"]]
        assert int(row["arr_usd"]) == example.arr_usd
        assert row["category"] == example.normalized_category
        assert _date(row["published_date"]) == example.parsed_date


def _install_fixtures(data_root: Path) -> None:
    paths = bronze_run_paths(data_root, EXECUTION_DATE)
    copies = {
        FIXTURES / "tech_news.csv": paths.articles_source,
        FIXTURES / "company_metadata.json": paths.companies_source,
        FIXTURES / "conversion_rates.json": paths.conversion_rates_source,
    }
    for source, destination in copies.items():
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
    aliases = company_aliases_path(data_root)
    aliases.parent.mkdir(parents=True, exist_ok=True)
    aliases.write_text("company_name,alias\n", encoding="utf-8")


def _vectors_by_text() -> dict[str, list[float]]:
    with (FIXTURES / "tech_news.csv").open(newline="", encoding="utf-8") as handle:
        rows = sorted(csv.DictReader(handle), key=lambda row: row["article_id"])
    vectors: dict[str, list[float]] = {}
    for index, row in enumerate(rows):
        values = [0.0] * EMBEDDING_DIMENSION
        values[0] = 1.0
        values[index + 1] = (len(rows) - index) / 10
        vectors[embedding_text(row["title"], row["summary"])] = values
    return vectors


def _expected_neighbors(article_id: str) -> list[str]:
    later_first = sorted((example.article_id for example in EXAMPLES), reverse=True)
    return [item for item in later_first if item != article_id][:3]


def _expected_letters() -> set[tuple[str, str, str]]:
    letters: set[tuple[str, str, str]] = set()
    for example in EXAMPLES:
        if example.arr_dead_letter is not None:
            letters.add(
                ("fact_arr_observation", example.article_id, example.arr_dead_letter)
            )
        if example.unresolved_reason is not None:
            letters.add(("dim_article", example.article_id, example.unresolved_reason))
    return letters


def _expected_latest() -> dict[str, tuple[str, int, date]]:
    latest: dict[str, tuple[str, int, date]] = {}
    for example in EXAMPLES:
        if not example.in_fact or example.company_id is None:
            continue
        if example.arr_usd is None:
            continue
        latest[example.company_id] = (
            example.article_id,
            example.arr_usd,
            example.parsed_date,
        )
    return latest


def _latest_by_company(rows: list[dict[str, str]]) -> dict[str, tuple[str, int, date]]:
    return {
        row["company_id"]: (
            row["article_id"],
            int(row["arr_usd"]),
            _date(row["observation_date"]),
        )
        for row in rows
    }


def _rows_by_id(database: Path, sql: str) -> dict[str, dict[str, object]]:
    return {str(row["article_id"]): row for row in _query(database, sql)}


def _query(database: Path, sql: str) -> list[dict[str, object]]:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        cursor = connection.execute(sql)
        names = [item[0] for item in cursor.description]
        return [
            dict(zip(names, row, strict=True)) for row in cursor.fetchall()
        ]
    finally:
        connection.close()


def _csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _rate(value: object) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value)).quantize(_RATE_QUANTUM)


def _text(value: object) -> str | None:
    if value is None:
        return None
    return str(value)


def _int_or_none(value: object) -> int | None:
    if value is None:
        return None
    return int(value)
