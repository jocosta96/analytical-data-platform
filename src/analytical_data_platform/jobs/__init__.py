"""Pipeline jobs. Each module handles one dataset."""

from analytical_data_platform.jobs.bronze_articles import run_bronze_articles_ingest
from analytical_data_platform.jobs.bronze_companies import run_bronze_companies_ingest
from analytical_data_platform.jobs.bronze_conversion_rates import (
    run_bronze_conversion_rates_ingest,
)
from analytical_data_platform.jobs.gold_ai_articles import run_gold_ai_articles
from analytical_data_platform.jobs.gold_arr_observations import (
    run_gold_arr_observations,
)
from analytical_data_platform.jobs.gold_articles import run_gold_articles
from analytical_data_platform.jobs.gold_companies import run_gold_companies
from analytical_data_platform.jobs.gold_dates import run_gold_dates
from analytical_data_platform.jobs.gold_embeddings import run_gold_embeddings
from analytical_data_platform.jobs.gold_similar_articles import (
    run_gold_similar_articles,
)
from analytical_data_platform.jobs.partitions import (
    bronze_run_paths,
    dead_letter_database,
    gold_export,
    gold_warehouse,
    logical_date_from_ds,
    silver_database,
    unresolved_names_export,
)
from analytical_data_platform.jobs.silver_articles import (
    ArticleSilverJob,
    run_silver_articles,
)
from analytical_data_platform.jobs.silver_companies import (
    CompanySilverJob,
    run_silver_companies,
)

__all__ = [
    "ArticleSilverJob",
    "CompanySilverJob",
    "bronze_run_paths",
    "dead_letter_database",
    "gold_export",
    "gold_warehouse",
    "logical_date_from_ds",
    "run_bronze_articles_ingest",
    "run_bronze_companies_ingest",
    "run_bronze_conversion_rates_ingest",
    "run_gold_ai_articles",
    "run_gold_arr_observations",
    "run_gold_articles",
    "run_gold_companies",
    "run_gold_dates",
    "run_gold_embeddings",
    "run_gold_similar_articles",
    "run_silver_articles",
    "run_silver_companies",
    "silver_database",
    "unresolved_names_export",
]
