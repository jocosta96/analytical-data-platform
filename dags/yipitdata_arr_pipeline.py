"""Daily bronze ingestion for the YipitData pipeline."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import TaskGroup, dag, task


@dag(
    dag_id="yipitdata_arr_pipeline",
    description="Ingest the article and company files for an Airflow execution date.",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["yipitdata", "bronze"],
)
def yipitdata_arr_pipeline() -> None:
    """Orchestrate bronze ingestion. The task does not transform rows."""

    with TaskGroup(group_id="ingestion"):

        @task
        def ingest_sources(ds: str, run_id: str) -> dict[str, object]:
            from analytical_data_platform.jobs.bronze_ingest import (
                logical_date_from_ds,
                run_bronze_ingest,
            )

            logical_date = logical_date_from_ds(ds)
            return run_bronze_ingest(
                logical_date=logical_date,
                pipeline_id=run_id,
                data_root=Path(os.environ.get("DATA_ROOT", "/opt/airflow/data")),
            )

        ingest_sources()


yipitdata_arr_pipeline()