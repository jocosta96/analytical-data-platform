"""Column lists for the gold warehouse tables and the AI export."""

import pyarrow as pa

DIM_COMPANY = "dim_company"
DIM_DATE = "dim_date"
DIM_ARTICLE = "dim_article"
FACT_ARR = "fact_arr_observation"
ARTICLE_EMBEDDINGS = "article_embeddings"
TOP_SIMILAR = "top_similar_articles"
LATEST_ARR_VIEW = "latest_company_arr"
QUARTERLY_ARR_VIEW = "quarterly_company_arr"

DIM_COMPANY_FIELDS = (
    ("company_id", pa.string()),
    ("company_name", pa.string()),
    ("industry", pa.string()),
    ("founded_year", pa.int64()),
    ("headquarters", pa.string()),
    ("employee_count", pa.int64()),
    ("is_public", pa.bool_()),
    ("stock_ticker", pa.string()),
)
DIM_DATE_FIELDS = (
    ("date_day", pa.date32()),
    ("year", pa.int64()),
    ("quarter", pa.int64()),
    ("month", pa.int64()),
)
DIM_ARTICLE_FIELDS = (
    ("article_id", pa.string()),
    ("company_id", pa.string()),
    ("title", pa.string()),
    ("summary", pa.string()),
    ("url", pa.string()),
    ("published_date", pa.date32()),
    ("category", pa.string()),
    ("original_category", pa.string()),
    ("original_company_name", pa.string()),
    ("original_revenue", pa.string()),
    ("arr_usd", pa.int64()),
    ("revenue_currency", pa.string()),
    ("conversion_rate", pa.decimal128(18, 10)),
    ("revenue_parse_status", pa.string()),
    ("company_match_status", pa.string()),
    ("company_match_method", pa.string()),
    ("company_match_score", pa.float64()),
    ("company_age", pa.int64()),
    ("company_size_category", pa.string()),
    ("source_file", pa.string()),
    ("source_checksum", pa.string()),
    ("pipeline_id", pa.string()),
    ("batch_id", pa.string()),
    ("processed_at", pa.timestamp("us", tz="UTC")),
)
FACT_ARR_FIELDS = (
    ("observation_id", pa.string()),
    ("company_id", pa.string()),
    ("article_id", pa.string()),
    ("observation_date", pa.date32()),
    ("arr_usd", pa.int64()),
    ("original_revenue", pa.string()),
    ("original_currency", pa.string()),
    ("conversion_rate", pa.decimal128(18, 10)),
    ("batch_id", pa.string()),
    ("created_at", pa.timestamp("us", tz="UTC")),
)

DIM_COMPANY_COLUMNS = tuple(name for name, _dtype in DIM_COMPANY_FIELDS)
DIM_DATE_COLUMNS = tuple(name for name, _dtype in DIM_DATE_FIELDS)
DIM_ARTICLE_COLUMNS = tuple(name for name, _dtype in DIM_ARTICLE_FIELDS)
FACT_ARR_COLUMNS = tuple(name for name, _dtype in FACT_ARR_FIELDS)
TOP_SIMILAR_FIELDS = (
    ("source_article_id", pa.string()),
    ("rank", pa.int32()),
    ("recommended_article_id", pa.string()),
    ("similarity_score", pa.float64()),
)
TOP_SIMILAR_COLUMNS = tuple(name for name, _dtype in TOP_SIMILAR_FIELDS)

UNRESOLVED_COLUMNS = (
    "article_id",
    "original_company_name",
    "method",
    "score",
    "reason_code",
)

SILVER_COMPANY_COLUMNS = (
    "company_id",
    "company_name",
    "industry",
    "founded_year",
    "headquarters",
    "employee_count",
    "is_public",
    "stock_ticker",
    "aliases",
)
SILVER_ARTICLE_COLUMNS = (
    "article_id",
    "title",
    "company_name",
    "published_date",
    "category",
    "original_category",
    "summary",
    "url",
    "original_revenue",
    "arr_usd",
    "revenue_currency",
    "conversion_rate",
    "revenue_parse_status",
    "source_file",
    "source_checksum",
    "pipeline_id",
)

AI_EXPORT_COLUMNS = (
    "article_id",
    "title",
    "company_name",
    "published_date",
    "category",
    "arr_usd",
    "summary",
    "url",
    "industry",
    "founded_year",
    "headquarters",
    "employee_count",
    "is_public",
    "stock_ticker",
    "company_age",
    "company_size_category",
    "embedding",
)

LATEST_ARR_VIEW_DDL = """
CREATE OR REPLACE VIEW latest_company_arr AS
SELECT
    company_id,
    arr_usd,
    observation_date,
    article_id
FROM fact_arr_observation
WHERE company_id IS NOT NULL
  AND observation_date IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY company_id
    ORDER BY observation_date DESC, article_id DESC
) = 1
"""

QUARTERLY_ARR_VIEW_DDL = """
CREATE OR REPLACE VIEW quarterly_company_arr AS
SELECT
    fact.company_id,
    dim_date.year,
    dim_date.quarter,
    fact.arr_usd,
    fact.observation_date,
    fact.article_id
FROM fact_arr_observation AS fact
INNER JOIN dim_date
    ON fact.observation_date = dim_date.date_day
WHERE fact.company_id IS NOT NULL
  AND fact.observation_date IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY fact.company_id, dim_date.year, dim_date.quarter
    ORDER BY fact.observation_date DESC, fact.article_id DESC
) = 1
"""
