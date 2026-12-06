"""AI article export DAG. Runs after embeddings."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    GOLD_AI_ARTICLES,
    GOLD_ARTICLE_EMBEDDINGS,
    GOLD_DIM_ARTICLE,
    GOLD_DIM_COMPANY,
)


@dag(
    dag_id="yipitdata_ai_articles",
    description=(
        "Export ai_articles_enriched.csv from the article dimension, "
        "company dimension, and article embeddings."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule=[GOLD_ARTICLE_EMBEDDINGS],
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "articles", "gold"],
)
def yipitdata_ai_articles() -> None:
    @task(
        inlets=[GOLD_DIM_ARTICLE, GOLD_DIM_COMPANY, GOLD_ARTICLE_EMBEDDINGS],
        outlets=[GOLD_AI_ARTICLES],
    )
    def export_ai_articles(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.gold_ai_articles import run_gold_ai_articles
        from analytical_data_platform.jobs.partitions import logical_date_from_ds

        return run_gold_ai_articles(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    export_ai_articles()  # pylint: disable=no-value-for-parameter


yipitdata_ai_articles()
