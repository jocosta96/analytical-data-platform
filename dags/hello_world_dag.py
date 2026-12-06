from datetime import datetime

from airflow.sdk import dag, task

from analytical_data_platform.main import main


@dag(
    dag_id="hello_world_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["example", "smoke-test"],
)
def hello_world_pipeline():
    @task
    def run_main_task() -> int:
        return main()

    run_main_task()


hello_world_pipeline()
