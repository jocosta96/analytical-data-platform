"""Article dimension DAG. Runs after silver articles and the company dimension."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    GOLD_DIM_ARTICLE,
    GOLD_DIM_COMPANY,
    SILVER_ARTICLES,
)


@dag(
    dag_id="yipitdata_dim_article",
    description=(
        "Match silver articles to the company dimension and load dim_article. "
        "Scheduled after silver articles and dim_company so the warehouse "
        "file has one writer."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule=[SILVER_ARTICLES, GOLD_DIM_COMPANY],
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "articles", "gold"],
)
def yipitdata_dim_article() -> None:
    @task(
        inlets=[SILVER_ARTICLES, GOLD_DIM_COMPANY],
        outlets=[GOLD_DIM_ARTICLE],
    )
    def load_dim_article(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.gold_articles import run_gold_articles
        from analytical_data_platform.jobs.partitions import logical_date_from_ds

        return run_gold_articles(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    load_dim_article()  # pylint: disable=no-value-for-parameter


yipitdata_dim_article()
