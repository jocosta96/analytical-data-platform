from bronze_common import BRONZE_DAG_START_DATE
from yipitdata_bronze_articles import yipitdata_bronze_articles
from yipitdata_bronze_companies import yipitdata_bronze_companies

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    RAW_COMPANY_METADATA_JSON,
    RAW_TECH_NEWS_CSV,
)


def test_articles_bronze_dag_schedule_and_lineage() -> None:
    dag = yipitdata_bronze_articles()

    assert dag.dag_id == "yipitdata_bronze_articles"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE
    assert "ingest_articles" in dag.task_ids

    task = dag.get_task("ingest_articles")
    assert RAW_TECH_NEWS_CSV in task.inlets
    assert BRONZE_ARTICLES in task.outlets


def test_companies_bronze_dag_schedule_and_lineage() -> None:
    dag = yipitdata_bronze_companies()

    assert dag.dag_id == "yipitdata_bronze_companies"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE
    assert "ingest_companies" in dag.task_ids

    task = dag.get_task("ingest_companies")
    assert RAW_COMPANY_METADATA_JSON in task.inlets
    assert BRONZE_COMPANIES in task.outlets