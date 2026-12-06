from bronze_common import BRONZE_DAG_START_DATE
from yipitdata_articles import yipitdata_articles
from yipitdata_companies import yipitdata_companies
from yipitdata_conversion_rates import yipitdata_conversion_rates

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    BRONZE_CONVERSION_RATES,
    RAW_COMPANY_METADATA_JSON,
    RAW_CONVERSION_RATES_JSON,
    RAW_TECH_NEWS_CSV,
    SILVER_ARTICLES,
    SILVER_COMPANIES,
)


def test_articles_dag_runs_bronze_then_silver() -> None:
    dag = yipitdata_articles()

    assert dag.dag_id == "yipitdata_articles"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE
    assert (
        dag.params["show_frames"] is False or dag.params["show_frames"].value is False
    )

    bronze = dag.get_task("ingest_articles")
    silver = dag.get_task("transform_articles")
    assert silver in bronze.downstream_list
    assert RAW_TECH_NEWS_CSV in bronze.inlets
    assert BRONZE_ARTICLES in bronze.outlets
    assert BRONZE_ARTICLES in silver.inlets
    assert BRONZE_CONVERSION_RATES in silver.inlets
    assert BRONZE_COMPANIES not in silver.inlets
    assert SILVER_ARTICLES in silver.outlets


def test_companies_dag_runs_bronze_then_silver() -> None:
    dag = yipitdata_companies()

    assert dag.dag_id == "yipitdata_companies"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE

    bronze = dag.get_task("ingest_companies")
    silver = dag.get_task("transform_companies")
    assert silver in bronze.downstream_list
    assert RAW_COMPANY_METADATA_JSON in bronze.inlets
    assert BRONZE_COMPANIES in bronze.outlets
    assert BRONZE_COMPANIES in silver.inlets
    assert SILVER_COMPANIES in silver.outlets


def test_conversion_rates_dag_ingests_bronze_only() -> None:
    dag = yipitdata_conversion_rates()

    assert dag.dag_id == "yipitdata_conversion_rates"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE

    bronze = dag.get_task("ingest_conversion_rates")
    assert RAW_CONVERSION_RATES_JSON in bronze.inlets
    assert BRONZE_CONVERSION_RATES in bronze.outlets
