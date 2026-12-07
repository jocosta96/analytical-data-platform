"""One pipeline DAG. Task groups are bronze, silver, and gold.

Each task calls one dataset job. Tasks that write the same DuckDB file run
one after another.
"""

from airflow.sdk import TaskGroup, dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    BRONZE_CONVERSION_RATES,
    DLQ_DEAD_LETTERS,
    GOLD_AI_ARTICLES,
    GOLD_ARTICLE_EMBEDDINGS,
    GOLD_DIM_ARTICLE,
    GOLD_DIM_COMPANY,
    GOLD_DIM_DATE,
    GOLD_FACT_ARR_OBSERVATION,
    GOLD_LATEST_ARR,
    GOLD_QUARTERLY_ARR,
    GOLD_TOP_SIMILAR_ARTICLES,
    RAW_COMPANY_METADATA_JSON,
    RAW_CONVERSION_RATES_JSON,
    RAW_TECH_NEWS_CSV,
    SILVER_ARTICLES,
    SILVER_COMPANIES,
)


@dag(
    dag_id="yipitdata_pipeline",
    description=(
        "Ingest sources, build silver, then load the warehouse and exports. "
        "Set show_frames to true to log each silver DataFrame."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    params={"show_frames": False},
    tags=["yipitdata"],
)
def yipitdata_pipeline() -> None:
    with TaskGroup(group_id="bronze", tooltip="Ingest one source file per task."):

        @task(inlets=[RAW_CONVERSION_RATES_JSON], outlets=[BRONZE_CONVERSION_RATES])
        def ingest_conversion_rates(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.bronze_conversion_rates import (
                run_bronze_conversion_rates_ingest,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_bronze_conversion_rates_ingest(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(inlets=[RAW_TECH_NEWS_CSV], outlets=[BRONZE_ARTICLES])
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

        @task(inlets=[RAW_COMPANY_METADATA_JSON], outlets=[BRONZE_COMPANIES])
        def ingest_companies(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.bronze_companies import (
                run_bronze_companies_ingest,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_bronze_companies_ingest(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        rates = ingest_conversion_rates()  # pylint: disable=no-value-for-parameter
        articles = ingest_articles()  # pylint: disable=no-value-for-parameter
        companies = ingest_companies()  # pylint: disable=no-value-for-parameter

    with TaskGroup(group_id="silver", tooltip="Standardize one dataset per task."):

        @task(inlets=[BRONZE_COMPANIES], outlets=[SILVER_COMPANIES])
        def transform_companies(
            ds: str, run_id: str, params: dict[str, object]
        ) -> dict[str, object]:
            from analytical_data_platform.jobs.partitions import logical_date_from_ds
            from analytical_data_platform.jobs.silver_companies import (
                run_silver_companies,
            )

            return run_silver_companies(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
                show_frames=bool(params.get("show_frames", False)),
            )

        @task(
            inlets=[BRONZE_ARTICLES, BRONZE_CONVERSION_RATES],
            outlets=[SILVER_ARTICLES],
        )
        def transform_articles(
            ds: str, run_id: str, params: dict[str, object]
        ) -> dict[str, object]:
            from analytical_data_platform.jobs.partitions import logical_date_from_ds
            from analytical_data_platform.jobs.silver_articles import (
                run_silver_articles,
            )

            return run_silver_articles(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
                show_frames=bool(params.get("show_frames", False)),
            )

        silver_companies = transform_companies()  # pylint: disable=no-value-for-parameter
        silver_articles = transform_articles()  # pylint: disable=no-value-for-parameter

    with TaskGroup(group_id="gold", tooltip="Load one warehouse dataset per task."):

        @task(inlets=[SILVER_COMPANIES], outlets=[GOLD_DIM_COMPANY])
        def load_dim_company(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_companies import run_gold_companies
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_companies(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(inlets=[SILVER_ARTICLES], outlets=[GOLD_DIM_DATE])
        def load_dim_date(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_dates import run_gold_dates
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_dates(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(
            inlets=[SILVER_ARTICLES, GOLD_DIM_COMPANY],
            outlets=[GOLD_DIM_ARTICLE, DLQ_DEAD_LETTERS],
        )
        def load_dim_article(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_articles import run_gold_articles
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_articles(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(
            inlets=[GOLD_DIM_ARTICLE, GOLD_DIM_DATE],
            outlets=[
                GOLD_FACT_ARR_OBSERVATION,
                GOLD_LATEST_ARR,
                GOLD_QUARTERLY_ARR,
                DLQ_DEAD_LETTERS,
            ],
        )
        def load_arr_observations(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_arr_observations import (
                run_gold_arr_observations,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_arr_observations(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(
            inlets=[SILVER_ARTICLES, GOLD_FACT_ARR_OBSERVATION],
            outlets=[GOLD_ARTICLE_EMBEDDINGS, DLQ_DEAD_LETTERS],
        )
        def generate_article_embeddings(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_embeddings import (
                run_gold_embeddings,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_embeddings(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(
            inlets=[GOLD_ARTICLE_EMBEDDINGS],
            outlets=[GOLD_TOP_SIMILAR_ARTICLES],
        )
        def load_top_similar_articles(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_similar_articles import (
                run_gold_similar_articles,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_similar_articles(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        @task(
            inlets=[GOLD_DIM_ARTICLE, GOLD_DIM_COMPANY, GOLD_ARTICLE_EMBEDDINGS],
            outlets=[GOLD_AI_ARTICLES],
        )
        def export_ai_articles(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.gold_ai_articles import (
                run_gold_ai_articles,
            )
            from analytical_data_platform.jobs.partitions import logical_date_from_ds

            return run_gold_ai_articles(
                logical_date=logical_date_from_ds(ds),
                pipeline_id=run_id,
                data_root=bronze_data_root(),
            )

        dim_company = load_dim_company()  # pylint: disable=no-value-for-parameter
        dim_date = load_dim_date()  # pylint: disable=no-value-for-parameter
        dim_article = load_dim_article()  # pylint: disable=no-value-for-parameter
        arr = load_arr_observations()  # pylint: disable=no-value-for-parameter
        embeddings = generate_article_embeddings()  # pylint: disable=no-value-for-parameter
        top_similar = load_top_similar_articles()  # pylint: disable=no-value-for-parameter
        ai_export = export_ai_articles()  # pylint: disable=no-value-for-parameter

    companies >> silver_companies
    [articles, rates, silver_companies] >> silver_articles
    silver_articles >> dim_company
    dim_company >> dim_date >> dim_article >> arr >> embeddings >> top_similar
    top_similar >> ai_export


yipitdata_pipeline()
