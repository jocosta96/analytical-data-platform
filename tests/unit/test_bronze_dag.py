from datetime import UTC, datetime

from yipitdata_arr_pipeline import yipitdata_arr_pipeline


def test_bronze_dag_schedules_daily_from_the_logical_date() -> None:
    dag = yipitdata_arr_pipeline()

    assert dag.dag_id == "yipitdata_arr_pipeline"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == datetime(2026, 12, 1, tzinfo=UTC)
    assert "ingestion.ingest_sources" in dag.task_ids
