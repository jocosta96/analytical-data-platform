"""Conversion rates DAG: bronze ingest only."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_CONVERSION_RATES,
    RAW_CONVERSION_RATES_JSON,
)


@dag(
    dag_id="yipitdata_conversion_rates",
    description="Ingest conversion_rates.json into bronze.",
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "conversion_rates"],
)
def yipitdata_conversion_rates() -> None:
    @task(
        inlets=[RAW_CONVERSION_RATES_JSON],
        outlets=[BRONZE_CONVERSION_RATES],
    )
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

    ingest_conversion_rates()  # pylint: disable=no-value-for-parameter


yipitdata_conversion_rates()
