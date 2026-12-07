"""Historical ARR stays when a silver article disappears."""

import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pandas as pd

from analytical_data_platform.engines.pandas_gold_arr import PandasArrGold
from analytical_data_platform.jobs.gold_arr_observations import (
    run_gold_arr_observations,
)
from analytical_data_platform.jobs.gold_articles import run_gold_articles
from analytical_data_platform.jobs.gold_companies import run_gold_companies
from analytical_data_platform.jobs.gold_dates import run_gold_dates
from analytical_data_platform.jobs.partitions import (
    dead_letter_database,
    gold_warehouse,
    silver_database,
)
from analytical_data_platform.rules.companies import company_id_for

LOGICAL = datetime(2026, 12, 6, tzinfo=UTC)
CLOCK_FIRST = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
CLOCK_SECOND = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
PIPELINE = "arr-merge"


def test_merge_keeps_removed_article_and_created_at(tmp_path: Path) -> None:
    root = _data_root(tmp_path)
    _load_dimensions(root)
    first = _load_arr(root, CLOCK_FIRST)
    assert first["observation_count"] == 2

    _delete_article(root, "A2")
    _load_dimensions(root)
    second = _load_arr(root, CLOCK_SECOND)
    facts = _facts(root)
    assert second["observation_count"] == 2
    assert set(facts["article_id"]) == {"A1", "A2"}
    kept = facts.loc[facts["article_id"] == "A2"].iloc[0]
    assert _utc(kept["created_at"]) == CLOCK_FIRST
    assert "A2" not in set(_fact_letters(root)["entity_id"])

    third = _load_arr(root, CLOCK_SECOND)
    assert third["observation_count"] == 2
    assert len(_facts(root)) == 2

    _update_arr(root, "A1", 120_000_000)
    _load_dimensions(root)
    _load_arr(root, datetime(2026, 12, 8, 12, 0, tzinfo=UTC))
    changed = _facts(root)
    current = changed.loc[changed["article_id"] == "A1"].iloc[0]
    assert int(current["arr_usd"]) == 120_000_000
    assert _utc(current["created_at"]) == CLOCK_FIRST
    assert len(changed) == 2


def test_invalid_arr_is_a_dead_letter_and_full_refresh_drops_history(
    tmp_path: Path,
) -> None:
    root = _data_root(tmp_path)
    _load_dimensions(root)
    _load_arr(root, CLOCK_FIRST)
    _delete_article(root, "A2")
    _load_dimensions(root)
    _load_arr(root, CLOCK_SECOND)

    articles = _frame(
        gold_warehouse(root),
        "SELECT article_id FROM dim_article",
    )
    assert set(articles["article_id"]) == {"A1", "A3", "A4"}
    assert set(_facts(root)["article_id"]) == {"A1", "A2"}

    letters = _fact_letters(root)
    reasons = {
        str(row.entity_id): str(row.reason_code) for row in letters.itertuples(index=False)
    }
    assert reasons == {"A3": "MISSING_ARR", "A4": "INVALID_ARR"}
    for row in letters.itertuples(index=False):
        payload = json.loads(str(row.payload))
        assert payload["article_id"] == row.entity_id
        assert "revenue_parse_status" in payload
    assert "A2" not in reasons

    refreshed = run_gold_arr_observations(
        logical_date=LOGICAL,
        pipeline_id=PIPELINE,
        data_root=root,
        full_refresh=True,
        load=PandasArrGold(clock=lambda: CLOCK_SECOND),
    )
    assert refreshed["full_refresh"] is True
    assert set(_facts(root)["article_id"]) == {"A1"}
    assert refreshed["observation_count"] == 1


def _load_dimensions(root: Path) -> None:
    run_gold_companies(logical_date=LOGICAL, pipeline_id=PIPELINE, data_root=root)
    run_gold_dates(logical_date=LOGICAL, pipeline_id=PIPELINE, data_root=root)
    run_gold_articles(logical_date=LOGICAL, pipeline_id=PIPELINE, data_root=root)


def _load_arr(root: Path, clock: datetime) -> dict[str, object]:
    return run_gold_arr_observations(
        logical_date=LOGICAL,
        pipeline_id=PIPELINE,
        data_root=root,
        load=PandasArrGold(clock=lambda: clock),
    )


def _data_root(tmp_path: Path) -> Path:
    root = tmp_path / "data"
    database = silver_database(root)
    database.parent.mkdir(parents=True, exist_ok=True)
    companies = pd.DataFrame(
        [
            {
                "company_id": company_id_for("OpenAI"),
                "company_name": "OpenAI",
                "industry": "AI_ML",
                "founded_year": 2015,
                "headquarters": "San Francisco",
                "employee_count": 5000,
                "is_public": False,
                "stock_ticker": None,
                "aliases": None,
            }
        ]
    )
    rows = [
        ("A1", 60_000_000, "VALID"),
        ("A2", 70_000_000, "VALID"),
        ("A3", None, "MISSING"),
        ("A4", None, "INVALID_FORMAT"),
    ]
    articles = pd.DataFrame(
        [
            {
                "article_id": article_id,
                "title": article_id,
                "company_name": "OpenAI",
                "published_date": date(2023, 6, 1),
                "category": "AI_ML",
                "original_category": "AI",
                "summary": "Body",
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
            for article_id, arr, status in rows
        ]
    )
    connection = duckdb.connect(str(database))
    try:
        connection.register("incoming_companies", companies)
        connection.register("incoming_articles", articles)
        connection.execute(
            "CREATE OR REPLACE TABLE companies AS SELECT * FROM incoming_companies"
        )
        connection.execute(
            "CREATE OR REPLACE TABLE articles AS SELECT * FROM incoming_articles"
        )
    finally:
        connection.close()
    return root


def _delete_article(root: Path, article_id: str) -> None:
    connection = duckdb.connect(str(silver_database(root)))
    try:
        connection.execute("DELETE FROM articles WHERE article_id = ?", [article_id])
    finally:
        connection.close()


def _update_arr(root: Path, article_id: str, arr_usd: int) -> None:
    connection = duckdb.connect(str(silver_database(root)))
    try:
        connection.execute(
            "UPDATE articles SET arr_usd = ? WHERE article_id = ?",
            [arr_usd, article_id],
        )
    finally:
        connection.close()


def _facts(root: Path) -> pd.DataFrame:
    return _frame(
        gold_warehouse(root),
        "SELECT article_id, arr_usd, created_at FROM fact_arr_observation",
    )


def _fact_letters(root: Path) -> pd.DataFrame:
    return _frame(
        dead_letter_database(root),
        """
        SELECT entity_id, reason_code, payload
        FROM dead_letters
        WHERE phase = 'gold' AND dataset = 'fact_arr_observation'
        """,
    )


def _frame(database: Path, sql: str) -> pd.DataFrame:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return connection.execute(sql).fetchdf()
    finally:
        connection.close()


def _utc(value: object) -> datetime:
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    return stamp.to_pydatetime()
