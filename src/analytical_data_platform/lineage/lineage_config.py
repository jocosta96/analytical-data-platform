"""Logical dataset identifiers emitted to Marquez through OpenLineage."""

from airflow.sdk import Asset

_LOGICAL_DATA_ROOT = "file://yipitdata"

RAW_TECH_NEWS_CSV = Asset(
    name="tech_news.csv",
    uri=f"{_LOGICAL_DATA_ROOT}/00_raw/flat_files/tech_news/tech_news.csv",
)

RAW_COMPANY_METADATA_JSON = Asset(
    name="company_metadata.json",
    uri=f"{_LOGICAL_DATA_ROOT}/00_raw/flat_files/company_metadata/company_metadata.json",
)

RAW_CONVERSION_RATES_JSON = Asset(
    name="conversion_rates.json",
    uri=(
        f"{_LOGICAL_DATA_ROOT}/00_raw/flat_files/currency_conversion_dates/"
        "conversion_rates.json"
    ),
)

BRONZE_ARTICLES = Asset(
    name="bronze.articles",
    uri=f"{_LOGICAL_DATA_ROOT}/10_bronze/articles",
)

BRONZE_COMPANIES = Asset(
    name="bronze.companies",
    uri=f"{_LOGICAL_DATA_ROOT}/10_bronze/companies",
)

BRONZE_CONVERSION_RATES = Asset(
    name="bronze.conversion_rates",
    uri=f"{_LOGICAL_DATA_ROOT}/10_bronze/conversion_rates",
)

SILVER_ARTICLES = Asset(
    name="silver.articles",
    uri=f"{_LOGICAL_DATA_ROOT}/20_silver/articles",
)

SILVER_COMPANIES = Asset(
    name="silver.companies",
    uri=f"{_LOGICAL_DATA_ROOT}/20_silver/companies",
)

GOLD_DIM_COMPANY = Asset(
    name="gold.dim_company",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/dim_company",
)

GOLD_DIM_DATE = Asset(
    name="gold.dim_date",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/dim_date",
)

GOLD_DIM_ARTICLE = Asset(
    name="gold.dim_article",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/dim_article",
)

GOLD_FACT_ARR_OBSERVATION = Asset(
    name="gold.fact_arr_observation",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/fact_arr_observation",
)

GOLD_LATEST_ARR = Asset(
    name="gold.latest_arr",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/latest_arr",
)

GOLD_QUARTERLY_ARR = Asset(
    name="gold.quarterly_arr",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/quarterly_arr",
)

GOLD_ARTICLE_EMBEDDINGS = Asset(
    name="gold.article_embeddings",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/article_embeddings",
)

GOLD_TOP_SIMILAR_ARTICLES = Asset(
    name="gold.top_similar_articles",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/top_similar_articles",
)

DLQ_DEAD_LETTERS = Asset(
    name="dlq.dead_letters",
    uri=f"{_LOGICAL_DATA_ROOT}/dlq/dead_letters",
)

GOLD_AI_ARTICLES = Asset(
    name="gold.ai_articles_enriched",
    uri=f"{_LOGICAL_DATA_ROOT}/30_gold/ai_articles_enriched",
)
