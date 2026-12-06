"""Bronze ingestion DAG for company metadata."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_COMPANIES,
    RAW_COMPANY_METADATA_JSON,
)


@dag(
    dag_id="yipitdata_bronze_companies",
    description="Ingest company_metadata.json into bronze companies for the Airflow logical date.",
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    tags=["yipitdata", "bronze", "companies"],
)
def yipitdata_bronze_companies() -> None:
    @task(
        inlets=[RAW_COMPANY_METADATA_JSON],
        outlets=[BRONZE_COMPANIES],
    )
    def ingest_companies(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.bronze_ingest import (
            logical_date_from_ds,
            run_bronze_companies_ingest,
        )

        return run_bronze_companies_ingest(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    ingest_companies()  # pylint: disable=no-value-for-parameter


yipitdata_bronze_companies()