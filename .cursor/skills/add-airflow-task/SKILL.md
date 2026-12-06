---
name: add-airflow-task
description: >-
  Add or change an Airflow task, DAG, schedule, retry, inlet, outlet, or XCom
  payload. Use when editing files under dags/ or wiring a job into Airflow.
---

# Add an Airflow task

Constraints are in `.cursor/rules/airflow.mdc` and `.cursor/rules/observability.mdc`. Task order is in `context/techinical_requirements.md` §8.2.

Current DAGs: `dags/yipitdata_articles.py` and `dags/yipitdata_companies.py`. Each DAG owns one dataset. Bronze is the first task and silver depends on it. Shared retries, timeout, and `DATA_ROOT` are in `dags/bronze_common.py`. Dataset assets are in `src/analytical_data_platform/lineage/lineage_config.py`.

## Steps

1. Add the task to the DAG for that dataset. Do not add a DAG for a layer. Leave `dags/hello_world_dag.py` as the smoke DAG. The silver task depends on the bronze task in the same DAG.
2. Import `analytical_data_platform` inside the task body. The articles tasks call `run_bronze_articles_ingest` and `run_silver_articles`. The companies tasks call `run_bronze_companies_ingest` and `run_silver_companies`. Return that dict.
3. Pass `ds` and `run_id`. `ds` becomes the logical date and selects the `dataset/YYYY/MM/DD` partition. `run_id` is `pipeline_id`. Read files from `bronze_data_root()` (`DATA_ROOT`, default `/opt/airflow/data`).
4. Declare OpenLineage inlets and outlets with the assets in `lineage_config.py`. Add a new asset there when the dataset is new.
5. The return value is paths, counts, checksums, and ids (`_bronze_task_payload`). It must stay XCom-sized.
6. Keep `retries`, `retry_delay`, and `execution_timeout` on `BRONZE_DAG_DEFAULT_ARGS`. The job must be safe to run again. Do not add a second task that writes the same DuckDB file.
7. If a new dependency is added to the project ensure to add it on the Dockerfile if needed
