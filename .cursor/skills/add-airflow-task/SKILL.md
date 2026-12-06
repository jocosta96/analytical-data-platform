---
name: add-airflow-task
description: >-
  Add or change an Airflow task, DAG, schedule, retry, inlet, outlet, or XCom
  payload. Use when editing files under dags/ or wiring a job into Airflow.
---

# Add an Airflow task

Constraints are in `.cursor/rules/airflow.mdc` and `.cursor/rules/observability.mdc`. Task order is in `context/techinical_requirements.md` §8.2.

Current DAGs: `dags/yipitdata_bronze_articles.py`, `dags/yipitdata_bronze_companies.py`. Shared retries, timeout, and `DATA_ROOT` are in `dags/bronze_common.py`. Dataset assets are in `src/analytical_data_platform/lineage/lineage_config.py`.

## Steps

1. Add the task to the bronze DAG that owns that source, or to a new DAG that follows the same shape. Leave `dags/hello_world_dag.py` as the smoke DAG.
2. Import `analytical_data_platform` inside the task body. The task calls `run_bronze_articles_ingest` or `run_bronze_companies_ingest` and returns that dict.
3. Pass `ds` and `run_id`. `ds` becomes the logical date and selects the `YYYY/MM/DD` partition. `run_id` is `pipeline_id`. Read files from `bronze_data_root()` (`DATA_ROOT`, default `/opt/airflow/data`).
4. Declare OpenLineage inlets and outlets with the assets in `lineage_config.py`. Add a new asset there when the dataset is new.
5. The return value is paths, counts, checksums, and ids (`_bronze_task_payload`). It must stay XCom-sized.
6. Keep `retries`, `retry_delay`, and `execution_timeout` on `BRONZE_DAG_DEFAULT_ARGS`. The job must be safe to run again. Do not add a second task that writes the same DuckDB file.
