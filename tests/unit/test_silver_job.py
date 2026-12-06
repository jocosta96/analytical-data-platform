import json
from datetime import UTC, date, datetime
from pathlib import Path

from analytical_data_platform.contracts.silver import (
    ArticleSilverRequest,
    ArticleSilverStats,
    ArticleSilverTransform,
)
from analytical_data_platform.jobs import silver_articles
from analytical_data_platform.jobs.partitions import bronze_run_paths, silver_database
from analytical_data_platform.jobs.silver_articles import main, run_silver_articles


def test_silver_database_is_one_file(tmp_path: Path) -> None:
    paths = bronze_run_paths(tmp_path, date(2026, 12, 5))

    assert paths.articles_source == (
        tmp_path / "00_raw/flat_files/tech_news/2026/12/05/tech_news.csv"
    )
    assert silver_database(tmp_path) == tmp_path / "20_silver/silver.duckdb"
    assert paths.articles_bronze == (
        tmp_path / "10_bronze/articles/2026/12/05/articles.parquet"
    )


class _RecordingArticles(ArticleSilverTransform):
    def __init__(self) -> None:
        self.request: ArticleSilverRequest | None = None

    def transform(self, request: ArticleSilverRequest) -> ArticleSilverStats:
        self.request = request
        return ArticleSilverStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            show_frames=request.show_frames,
            database_path=request.database_path,
            articles_checksum="a",
            articles_bronze_checksum="c",
            conversion_rates_bronze_checksum="r",
            transformed_at=datetime(2026, 12, 5, 3, 4, tzinfo=UTC),
            article_count=2,
            valid_revenue_count=1,
            missing_revenue_count=1,
            undisclosed_revenue_count=0,
            invalid_revenue_count=0,
            unsupported_currency_count=0,
            valid_date_count=2,
            missing_date_count=0,
            invalid_date_count=0,
            unmapped_category_count=0,
            ai_related_count=1,
        )


def test_run_silver_articles_passes_show_frames_and_returns_stats(
    tmp_path: Path,
) -> None:
    engine = _RecordingArticles()

    payload = run_silver_articles(
        logical_date=datetime(2026, 12, 5, tzinfo=UTC),
        pipeline_id="manual__2026-12-05",
        data_root=tmp_path,
        show_frames=True,
        transform=engine,
    )

    assert engine.request is not None
    assert engine.request.show_frames is True
    assert engine.request.database_path == tmp_path / "20_silver/silver.duckdb"
    assert payload["dataset"] == "articles"
    assert payload["show_frames"] is True
    assert payload["article_count"] == 2
    assert payload["database_path"] == str(tmp_path / "20_silver/silver.duckdb")
    assert "companies_path" not in payload
    assert "records" not in payload


def test_run_silver_articles_defaults_show_frames_off(tmp_path: Path) -> None:
    engine = _RecordingArticles()

    run_silver_articles(
        logical_date=datetime(2026, 12, 5, tzinfo=UTC),
        pipeline_id="manual__2026-12-05",
        data_root=tmp_path,
        transform=engine,
    )

    assert engine.request is not None
    assert engine.request.show_frames is False


def test_local_main_runs_articles_with_frames(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    called: dict[str, object] = {}

    def articles(**kwargs: object) -> dict[str, object]:
        called["articles"] = kwargs
        return {"dataset": "articles", "article_count": 4, "show_frames": True}

    monkeypatch.setattr(silver_articles, "run_silver_articles", articles)

    code = main(
        [
            "--date",
            "2026-12-05",
            "--data-root",
            str(tmp_path),
            "--show-frames",
        ]
    )

    assert code == 0
    assert not hasattr(silver_articles, "run_silver_companies")
    assert called["articles"]["show_frames"] is True
    assert called["articles"]["data_root"] == tmp_path
    printed = json.loads(capsys.readouterr().out)
    assert printed["article_count"] == 4
