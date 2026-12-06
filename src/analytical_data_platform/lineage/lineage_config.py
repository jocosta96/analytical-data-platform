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
