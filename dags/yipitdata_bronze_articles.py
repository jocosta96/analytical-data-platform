"""Bronze ingestion DAG for tech news articles."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    RAW_TECH_NEWS_CSV,
)


@dag(
    dag_id="yipitdata_bronze_articles",
    description="Ingest tech_news.csv into bronze articles for the Airflow logical date.",
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "bronze", "articles"],
)
def yipitdata_bronze_articles() -> None:
    @task(
        inlets=[RAW_TECH_NEWS_CSV],
        outlets=[BRONZE_ARTICLES],
    )
    def ingest_articles(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.bronze_ingest import (
            logical_date_from_ds,
            run_bronze_articles_ingest,
        )

        return run_bronze_articles_ingest(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    ingest_articles()  # pylint: disable=no-value-for-parameter


yipitdata_bronze_articles()