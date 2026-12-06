from bronze_common import BRONZE_DAG_START_DATE
from yipitdata_ai_articles import yipitdata_ai_articles
from yipitdata_arr_observations import yipitdata_arr_observations
from yipitdata_article_embeddings import yipitdata_article_embeddings
from yipitdata_articles import yipitdata_articles
from yipitdata_companies import yipitdata_companies
from yipitdata_conversion_rates import yipitdata_conversion_rates
from yipitdata_dim_article import yipitdata_dim_article

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    BRONZE_CONVERSION_RATES,
    GOLD_AI_ARTICLES,
    GOLD_ARTICLE_EMBEDDINGS,
    GOLD_DIM_ARTICLE,
    GOLD_DIM_COMPANY,
    GOLD_FACT_ARR_OBSERVATION,
    GOLD_LATEST_ARR,
    GOLD_QUARTERLY_ARR,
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
    gold = dag.get_task("load_dim_company")
    assert silver in bronze.downstream_list
    assert gold in silver.downstream_list
    assert RAW_COMPANY_METADATA_JSON in bronze.inlets
    assert BRONZE_COMPANIES in bronze.outlets
    assert BRONZE_COMPANIES in silver.inlets
    assert SILVER_COMPANIES in silver.outlets
    assert SILVER_COMPANIES in gold.inlets
    assert GOLD_DIM_COMPANY in gold.outlets


def test_conversion_rates_dag_ingests_bronze_only() -> None:
    dag = yipitdata_conversion_rates()

    assert dag.dag_id == "yipitdata_conversion_rates"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.start_date == BRONZE_DAG_START_DATE

    bronze = dag.get_task("ingest_conversion_rates")
    assert RAW_CONVERSION_RATES_JSON in bronze.inlets
    assert BRONZE_CONVERSION_RATES in bronze.outlets


def test_gold_dags_write_the_warehouse_one_dataset_at_a_time() -> None:
    article = yipitdata_dim_article()
    arr = yipitdata_arr_observations()
    embeddings = yipitdata_article_embeddings()
    ai_export = yipitdata_ai_articles()

    article_task = article.get_task("load_dim_article")
    arr_task = arr.get_task("load_arr_observations")
    embedding_task = embeddings.get_task("generate_article_embeddings")
    export_task = ai_export.get_task("export_ai_articles")

    assert article.dag_id == "yipitdata_dim_article"
    assert arr.dag_id == "yipitdata_arr_observations"
    assert embeddings.dag_id == "yipitdata_article_embeddings"
    assert ai_export.dag_id == "yipitdata_ai_articles"
    assert SILVER_ARTICLES in article_task.inlets
    assert GOLD_DIM_COMPANY in article_task.inlets
    assert GOLD_DIM_ARTICLE in article_task.outlets
    assert GOLD_DIM_ARTICLE in arr_task.inlets
    assert GOLD_FACT_ARR_OBSERVATION in arr_task.outlets
    assert GOLD_LATEST_ARR in arr_task.outlets
    assert GOLD_QUARTERLY_ARR in arr_task.outlets
    assert SILVER_ARTICLES in embedding_task.inlets
    assert GOLD_FACT_ARR_OBSERVATION in embedding_task.inlets
    assert GOLD_ARTICLE_EMBEDDINGS in embedding_task.outlets
    assert GOLD_ARTICLE_EMBEDDINGS in export_task.inlets
    assert GOLD_DIM_ARTICLE in export_task.inlets
    assert GOLD_DIM_COMPANY in export_task.inlets
    assert GOLD_AI_ARTICLES in export_task.outlets
    assert article_task.downstream_list == []
    assert len(article.tasks) == 1
    assert len(arr.tasks) == 1
    assert len(embeddings.tasks) == 1
    assert len(ai_export.tasks) == 1
