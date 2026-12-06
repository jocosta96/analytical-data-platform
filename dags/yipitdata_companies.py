"""Companies DAG: bronze ingest, then silver transform."""

from airflow.sdk import dag, task
from bronze_common import (
    BRONZE_DAG_DEFAULT_ARGS,
    BRONZE_DAG_START_DATE,
    bronze_data_root,
)

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_COMPANIES,
    GOLD_DIM_COMPANY,
    RAW_COMPANY_METADATA_JSON,
    SILVER_COMPANIES,
)


@dag(
    dag_id="yipitdata_companies",
    description=(
        "Ingest company_metadata.json into bronze, standardize those companies, "
        "then load the company dimension. "
        "Set show_frames to true to log each silver DataFrame."
    ),
    start_date=BRONZE_DAG_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=BRONZE_DAG_DEFAULT_ARGS,
    params={"show_frames": False},
    tags=["yipitdata", "companies"],
)
def yipitdata_companies() -> None:
    @task(
        inlets=[RAW_COMPANY_METADATA_JSON],
        outlets=[BRONZE_COMPANIES],
    )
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

    @task(
        inlets=[BRONZE_COMPANIES],
        outlets=[SILVER_COMPANIES],
    )
    def transform_companies(
        ds: str, run_id: str, params: dict[str, object]
    ) -> dict[str, object]:
        from analytical_data_platform.jobs.partitions import logical_date_from_ds
        from analytical_data_platform.jobs.silver_companies import run_silver_companies

        return run_silver_companies(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
            show_frames=bool(params.get("show_frames", False)),
        )

    @task(
        inlets=[SILVER_COMPANIES],
        outlets=[GOLD_DIM_COMPANY],
    )
    def load_dim_company(ds: str, run_id: str) -> dict[str, object]:
        from analytical_data_platform.jobs.gold_companies import run_gold_companies
        from analytical_data_platform.jobs.partitions import logical_date_from_ds

        return run_gold_companies(
            logical_date=logical_date_from_ds(ds),
            pipeline_id=run_id,
            data_root=bronze_data_root(),
        )

    bronze = ingest_companies()  # pylint: disable=no-value-for-parameter
    silver = transform_companies()  # pylint: disable=no-value-for-parameter
    gold = load_dim_company()  # pylint: disable=no-value-for-parameter
    bronze >> silver >> gold


yipitdata_companies()
