"""Article embedding DAG. Runs after ARR so the warehouse has one writer."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    GOLD_ARTICLE_EMBEDDINGS,
    GOLD_FACT_ARR_OBSERVATION,
    SILVER_ARTICLES,
)


@dag(
    dag_id="yipitdata_article_embeddings",
    description=(
        "Embed every silver article and write article_embeddings. "
        "Scheduled after ARR observations so warehouse writes stay ordered."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule=[GOLD_FACT_ARR_OBSERVATION],
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "embeddings", "gold"],
)
def yipitdata_article_embeddings() -> None:
    @task(
        inlets=[SILVER_ARTICLES, GOLD_FACT_ARR_OBSERVATION],
        outlets=[GOLD_ARTICLE_EMBEDDINGS],
    )
    def generate_article_embeddings(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.gold_embeddings import run_gold_embeddings
        from analytical_data_platform.jobs.partitions import logical_date_from_ds

        return run_gold_embeddings(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    generate_article_embeddings()  # pylint: disable=no-value-for-parameter


yipitdata_article_embeddings()
