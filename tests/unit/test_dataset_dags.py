from bronze_common import BRONZE_DAG_START_DATE
from yipitdata_pipeline import yipitdata_pipeline

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    BRONZE_CONVERSION_RATES,
    DLQ_DEAD_LETTERS,
    GOLD_AI_ARTICLES,
    GOLD_ARTICLE_EMBEDDINGS,
    GOLD_DIM_ARTICLE,
    GOLD_DIM_COMPANY,
    GOLD_DIM_DATE,
    GOLD_FACT_ARR_OBSERVATION,
    GOLD_LATEST_ARR,
    GOLD_QUARTERLY_ARR,
    GOLD_TOP_SIMILAR_ARTICLES,
    RAW_COMPANY_METADATA_JSON,
    RAW_CONVERSION_RATES_JSON,
    RAW_TECH_NEWS_CSV,
    SILVER_ARTICLES,
    SILVER_COMPANIES,
)


def test_pipeline_dag_groups_tasks_and_serializes_duckdb_writers() -> None:
    dag = yipitdata_pipeline()

    assert dag.dag_id == "yipitdata_pipeline"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.start_date == BRONZE_DAG_START_DATE
    assert (
        dag.params["show_frames"] is False or dag.params["show_frames"].value is False
    )
    assert set(dag.task_group_dict) >= {"bronze", "silver", "gold"}

    rates = dag.get_task("bronze.ingest_conversion_rates")
    articles = dag.get_task("bronze.ingest_articles")
    companies = dag.get_task("bronze.ingest_companies")
    silver_companies = dag.get_task("silver.transform_companies")
    silver_articles = dag.get_task("silver.transform_articles")
    dim_company = dag.get_task("gold.load_dim_company")
    dim_date = dag.get_task("gold.load_dim_date")
    dim_article = dag.get_task("gold.load_dim_article")
    arr = dag.get_task("gold.load_arr_observations")
    embeddings = dag.get_task("gold.generate_article_embeddings")
    top_similar = dag.get_task("gold.load_top_similar_articles")
    ai_export = dag.get_task("gold.export_ai_articles")

    assert articles not in companies.downstream_list
    assert companies not in articles.downstream_list
    assert rates not in articles.downstream_list
    assert silver_companies in companies.downstream_list
    assert silver_articles in articles.downstream_list
    assert silver_articles in rates.downstream_list
    assert silver_articles in silver_companies.downstream_list
    assert dim_company in silver_articles.downstream_list
    assert dim_date in dim_company.downstream_list
    assert dim_article in dim_date.downstream_list
    assert arr in dim_article.downstream_list
    assert embeddings in arr.downstream_list
    assert top_similar in embeddings.downstream_list
    assert ai_export in top_similar.downstream_list

    assert RAW_CONVERSION_RATES_JSON in rates.inlets
    assert BRONZE_CONVERSION_RATES in rates.outlets
    assert RAW_TECH_NEWS_CSV in articles.inlets
    assert BRONZE_ARTICLES in articles.outlets
    assert RAW_COMPANY_METADATA_JSON in companies.inlets
    assert BRONZE_COMPANIES in companies.outlets
    assert BRONZE_COMPANIES in silver_companies.inlets
    assert SILVER_COMPANIES in silver_companies.outlets
    assert BRONZE_ARTICLES in silver_articles.inlets
    assert BRONZE_CONVERSION_RATES in silver_articles.inlets
    assert BRONZE_COMPANIES not in silver_articles.inlets
    assert SILVER_ARTICLES in silver_articles.outlets
    assert SILVER_COMPANIES in dim_company.inlets
    assert GOLD_DIM_COMPANY in dim_company.outlets
    assert SILVER_ARTICLES in dim_date.inlets
    assert GOLD_DIM_DATE in dim_date.outlets
    assert GOLD_DIM_DATE in arr.inlets
    assert SILVER_ARTICLES in dim_article.inlets
    assert GOLD_DIM_COMPANY in dim_article.inlets
    assert GOLD_DIM_ARTICLE in dim_article.outlets
    assert DLQ_DEAD_LETTERS in dim_article.outlets
    assert GOLD_DIM_ARTICLE in arr.inlets
    assert GOLD_FACT_ARR_OBSERVATION in arr.outlets
    assert GOLD_LATEST_ARR in arr.outlets
    assert GOLD_QUARTERLY_ARR in arr.outlets
    assert DLQ_DEAD_LETTERS in arr.outlets
    assert SILVER_ARTICLES in embeddings.inlets
    assert GOLD_FACT_ARR_OBSERVATION in embeddings.inlets
    assert GOLD_ARTICLE_EMBEDDINGS in embeddings.outlets
    assert DLQ_DEAD_LETTERS in embeddings.outlets
    assert GOLD_ARTICLE_EMBEDDINGS in top_similar.inlets
    assert GOLD_TOP_SIMILAR_ARTICLES in top_similar.outlets
    assert GOLD_DIM_ARTICLE in ai_export.inlets
    assert GOLD_DIM_COMPANY in ai_export.inlets
    assert GOLD_ARTICLE_EMBEDDINGS in ai_export.inlets
    assert GOLD_AI_ARTICLES in ai_export.outlets
