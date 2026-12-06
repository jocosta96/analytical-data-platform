"""ARR observation DAG. Runs after the article dimension."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    GOLD_DIM_ARTICLE,
    GOLD_FACT_ARR_OBSERVATION,
    GOLD_LATEST_ARR,
    GOLD_QUARTERLY_ARR,
)


@dag(
    dag_id="yipitdata_arr_observations",
    description=(
        "Build fact_arr_observation and the latest and quarterly ARR exports "
        "from dim_article."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule=[GOLD_DIM_ARTICLE],
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "arr", "gold"],
)
def yipitdata_arr_observations() -> None:
    @task(
        inlets=[GOLD_DIM_ARTICLE],
        outlets=[GOLD_FACT_ARR_OBSERVATION, GOLD_LATEST_ARR, GOLD_QUARTERLY_ARR],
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

    load_arr_observations()  # pylint: disable=no-value-for-parameter


yipitdata_arr_observations()
