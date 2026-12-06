"""OpenLineage logical datasets for Airflow task inlets and outlets."""

from analytical_data_platform.lineage.lineage_config import (
    BRONZE_ARTICLES,
    BRONZE_COMPANIES,
    RAW_COMPANY_METADATA_JSON,
    RAW_TECH_NEWS_CSV,
)

__all__ = [
    "BRONZE_ARTICLES",
    "BRONZE_COMPANIES",
    "RAW_COMPANY_METADATA_JSON",
    "RAW_TECH_NEWS_CSV",
]
