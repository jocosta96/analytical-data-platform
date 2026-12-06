"""Articles DAG: bronze ingest, then silver transform."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_CONVERSION_RATES,
    RAW_TECH_NEWS_CSV,
    SILVER_ARTICLES,
)


@dag(
    dag_id="yipitdata_articles",
    description=(
        "Ingest tech_news.csv into bronze, then standardize those articles. "
        "Set show_frames to true to log each silver DataFrame."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    params={"show_frames": False},
    tags=["yipitdata", "articles"],
)
def yipitdata_articles() -> None:
    @task(
        inlets=[RAW_TECH_NEWS_CSV],
        outlets=[BRONZE_ARTICLES],
    )
    def ingest_articles(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.bronze_articles import (
            run_bronze_articles_ingest,
        )
        from analytical_data_platform.jobs.partitions import logical_date_from_ds

        return run_bronze_articles_ingest(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    @task(
        inlets=[BRONZE_ARTICLES, BRONZE_CONVERSION_RATES],
        outlets=[SILVER_ARTICLES],
    )
    def transform_articles(
        ds: str, run_id: str, params: dict[str, object]
    ) -> dict[str, object]:
        from analytical_data_platform.jobs.partitions import logical_date_from_ds
        from analytical_data_platform.jobs.silver_articles import run_silver_articles

        return run_silver_articles(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
            show_frames=bool(params.get("show_frames", False)),
        )

    bronze = ingest_articles()  # pylint: disable=no-value-for-parameter
    silver = transform_articles()  # pylint: disable=no-value-for-parameter
    bronze >> silver


yipitdata_articles()
