# Technical Requirements Guide
## YipitData Data Engineering Pipeline

**Version:** 2.0  
**Status:** Current  
**Purpose:** Technology choices, job interfaces, storage layout, and typed schemas.

Business rules and acceptance criteria are in `context/functional_requirements.md`. The model grain, lineage story, and behavior across batches are in `context/architecture.md`. The picture of how the architecture answers those requirements is in `context/solution-diagram.md`. Commands are in `README.md`. Job return values are in `src/README.md`.

Column lists below match `src/analytical_data_platform/engines/silver_schema.py` and `src/analytical_data_platform/engines/gold_schema.py`. Change the code and this guide together.

---

## 1. Technology

| Component | Choice |
|---|---|
| Language | Python 3.11 |
| Orchestration | Apache Airflow 3.4.0 |
| Current engine | Pandas. A later engine implements the same job. |
| Bronze files | Parquet, explicit Arrow schema, no Pandas schema metadata |
| Silver and gold | DuckDB files on the local filesystem |
| Embeddings | `sentence-transformers/all-MiniLM-L6-v2`, revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41` in `rules/embeddings.py` |
| Vectors | DuckDB `FLOAT[384]` |
| Lineage | OpenLineage assets on Airflow tasks, Marquez as the backend |
| Quality | Ruff, Pytest, Codacy, GitHub Actions |
| Runtime | Docker Compose for Airflow and Marquez. `uv` for a local Python run |

The local batch is about 750 articles. Spark, Delta Lake, and Unity Catalog are out of this build. Unity Catalog catalogs Delta and Iceberg tables and does not catalog `warehouse.duckdb`.

Callers, including Airflow, receive paths, counts, and checksums. They do not receive rows or DataFrames. Single-value rules live in `src/analytical_data_platform/rules/` and do not import Pandas or DuckDB.

---

## 2. Repository

```text
analytical-data-platform/
├── dags/yipitdata_pipeline.py          pipeline DAG
├── dags/bronze_common.py               shared Airflow settings
├── dags/hello_world_dag.py             smoke DAG
├── src/analytical_data_platform/
│   ├── contracts/                      request and stats types
│   ├── engines/                        Pandas and DuckDB writers, schemas
│   ├── jobs/                           one module per dataset
│   ├── rules/                          revenue, dates, categories, companies, ARR, embeddings
│   ├── schemas/                        source-file structure
│   └── lineage/lineage_config.py       OpenLineage asset names
├── tests/{unit,integration,contract,acceptance}/
├── context/                            functional, technical, and architecture guides
├── data/                               local inputs and outputs
├── .github/workflows/ci-cd.yml
├── Dockerfile
├── docker-compose.yaml
├── pyproject.toml
└── uv.lock
```

Dependencies are declared in `pyproject.toml` and locked with `uv.lock`. There is no root `requirements.txt`.

---

## 3. Job interfaces

`BronzeIngest.ingest(request) -> IngestStats` reads one source file and writes one Parquet dataset. `IngestStats` carries the batch id, source path, SHA-256 checksum, ingestion timestamp, bronze path, optional reject path, record count, and reject count.

A file that fails its structural contract raises `SourceStructureError` and writes no Parquet for that file. A malformed record is appended to the reject Parquet. Valid rows are still written.

`transform(request) -> stats` is the silver contract. Article silver reads bronze articles and the conversion-rate bronze file for the same logical date. Company silver reads bronze companies. `show_frames` defaults to false. When true, the engine logs that dataset's frames. The stats contain the database path, a content checksum, and quality counts.

Gold is one load per dataset: `gold_companies`, `gold_dates`, `gold_articles`, `gold_arr_observations`, `gold_embeddings`, `gold_similar_articles`, and `gold_ai_articles`. Each writes its table or export and returns stats. The article load is where company matching runs. It reads `articles` and `companies` from `data/20_silver/silver.duckdb`.

Replacing Pandas means a new implementation of these jobs, contract tests, and a check that the written files match. SQL dialects and transactions still differ by engine.

---

## 4. Storage layout

```text
data/
├── 00_raw/flat_files/
│   ├── tech_news/YYYY/MM/DD/tech_news.csv
│   ├── company_metadata/YYYY/MM/DD/company_metadata.json
│   └── currency_conversion_dates/YYYY/MM/DD/conversion_rates.json
├── 10_bronze/
│   ├── articles/YYYY/MM/DD/articles.parquet
│   ├── companies/YYYY/MM/DD/companies.parquet
│   └── conversion_rates/YYYY/MM/DD/conversion_rates.parquet
├── 20_silver/silver.duckdb
├── 30_gold/
│   ├── warehouse.duckdb
│   └── exports/
└── dlq/
    ├── dead_letters.duckdb
    └── exports/unresolved_company_names.csv
```

Reject Parquet files, when present, sit next to the bronze dataset as `articles_rejects.parquet` or `companies_rejects.parquet`. Raw files stay immutable during a normal run. The partition order is `dataset/YYYY/MM/DD`.

Bronze rows add `source_file`, `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, and `batch_id`. CSV fields stay strings.

`conversion_rates` bronze stores one row per pair with `rate_pair`, `dividend`, and `divisor`. `rules/conversion_rates.py` turns that pair into a `Decimal` USD rate with `dividend / divisor`. Supported currencies are USD, EUR, GBP, and JPY.

---

## 5. Schemas

### 5.1 Silver `articles`

Primary key `article_id`.

| Column | Type |
|---|---|
| article_id | VARCHAR |
| title | VARCHAR |
| company_name | VARCHAR |
| published_date | DATE |
| original_published_date | VARCHAR |
| date_parse_status | VARCHAR |
| category | VARCHAR |
| original_category | VARCHAR |
| category_status | VARCHAR |
| arr_usd | BIGINT |
| original_revenue | VARCHAR |
| revenue_currency | VARCHAR |
| conversion_rate | DECIMAL(18, 10) |
| revenue_parse_status | VARCHAR |
| summary | VARCHAR |
| url | VARCHAR |
| author | VARCHAR |
| word_count | VARCHAR |
| is_ai_related | BOOLEAN |
| source_file | VARCHAR |
| source_path | VARCHAR |
| source_checksum | VARCHAR |
| source_modified_at | TIMESTAMP |
| ingested_at | TIMESTAMP |
| execution_date | DATE |
| pipeline_id | VARCHAR |
| batch_id | VARCHAR |
| transform_pipeline_id | VARCHAR |
| transformed_at | TIMESTAMP |

`is_ai_related` follows the article category. Company attributes are not columns on this table.

### 5.2 Silver `companies`

Primary key `company_id`.

| Column | Type |
|---|---|
| company_id | VARCHAR |
| company_name | VARCHAR |
| industry | VARCHAR |
| original_industry | VARCHAR |
| industry_status | VARCHAR |
| founded_year | BIGINT |
| headquarters | VARCHAR |
| employee_count | BIGINT |
| company_size_category | VARCHAR |
| is_public | BOOLEAN |
| stock_ticker | VARCHAR |
| aliases | VARCHAR |
| source_file | VARCHAR |
| source_path | VARCHAR |
| source_checksum | VARCHAR |
| source_modified_at | TIMESTAMP |
| ingested_at | TIMESTAMP |
| execution_date | DATE |
| pipeline_id | VARCHAR |
| batch_id | VARCHAR |
| transform_pipeline_id | VARCHAR |
| transformed_at | TIMESTAMP |

`company_id` is the SHA-256 of the case-folded canonical name with collapsed whitespace (`rules/companies.py`). Matching uses a separate comparison key in that module. `aliases` is a JSON list of strings filled from `data/reference/company_aliases.csv` (`company_name`, `alias`). The vendor company file does not carry aliases. A `company_name` missing from the company batch fails the silver companies job.

A rerun deletes rows for that `execution_date` and rows whose business key is in the incoming batch, then inserts the batch. If the stored column list differs from the schema above, the table is dropped and created again before the insert. Rerun the dates that must remain after that drop.

### 5.3 Gold tables

Database: `data/30_gold/warehouse.duckdb`.

**dim_company** — one row per silver company. Primary key `company_id`.

| Column | Type |
|---|---|
| company_id | VARCHAR |
| company_name | VARCHAR |
| industry | VARCHAR |
| founded_year | BIGINT |
| headquarters | VARCHAR |
| employee_count | BIGINT |
| is_public | BOOLEAN |
| stock_ticker | VARCHAR |

**dim_date** — one row per publication date. Primary key `date_day`. Year, quarter, and month used for aggregation come from this table.

| Column | Type |
|---|---|
| date_day | DATE |
| year | BIGINT |
| quarter | BIGINT |
| month | BIGINT |

**dim_article** — one row per silver article, including articles with no usable ARR. Primary key `article_id`.

| Column | Type |
|---|---|
| article_id | VARCHAR |
| company_id | VARCHAR |
| title | VARCHAR |
| summary | VARCHAR |
| url | VARCHAR |
| published_date | DATE |
| category | VARCHAR |
| original_category | VARCHAR |
| original_company_name | VARCHAR |
| original_revenue | VARCHAR |
| arr_usd | BIGINT |
| revenue_currency | VARCHAR |
| conversion_rate | DECIMAL(18, 10) |
| revenue_parse_status | VARCHAR |
| company_match_status | VARCHAR |
| company_match_method | VARCHAR |
| company_match_score | DOUBLE |
| company_age | BIGINT |
| company_size_category | VARCHAR |
| source_file | VARCHAR |
| source_checksum | VARCHAR |
| pipeline_id | VARCHAR |
| batch_id | VARCHAR |
| processed_at | TIMESTAMP |

**fact_arr_observation** — one row per valid article ARR. Primary key `observation_id`, the SHA-256 of `article_id`.

| Column | Type |
|---|---|
| observation_id | VARCHAR |
| company_id | VARCHAR |
| article_id | VARCHAR |
| observation_date | DATE |
| arr_usd | BIGINT |
| original_revenue | VARCHAR |
| original_currency | VARCHAR |
| conversion_rate | DECIMAL(18, 10) |
| batch_id | VARCHAR |
| created_at | TIMESTAMP |

The default load merges on `observation_id`. Equal measurement fields leave `created_at`. Changed measurements update and leave `created_at`. A new id is inserted. An id missing from the current article snapshot is kept. `--full-refresh` deletes the table and inserts the current frame. `dim_company`, `dim_date`, and `dim_article` are always delete-then-insert snapshots of current silver. A gold table whose stored columns differ from this list is dropped and created again on the next load of that table.

There is no `pipeline_batch` table. Batch identity is `batch_id` and `pipeline_id` on the rows, plus the stats each job returns.

**article_embeddings** — one row per article and model revision. Primary key `(article_id, model_version)`.

| Column | Type |
|---|---|
| article_id | VARCHAR |
| model_name | VARCHAR |
| model_version | VARCHAR |
| embedding_dimension | INTEGER |
| embedding | FLOAT[384] |
| content_hash | VARCHAR |
| generated_at | TIMESTAMP |

`model_version` is `MODEL_REVISION`, not the sentence-transformers package version. The embedding text is `title + ". " + summary`. A reused row keeps its stored `generated_at` when the content hash and revision are unchanged.

**top_similar_articles** — one row per source article and rank. The source article is excluded. Rank is 1 to 3.

| Column | Type |
|---|---|
| source_article_id | VARCHAR |
| rank | INTEGER |
| recommended_article_id | VARCHAR |
| similarity_score | DOUBLE |

### 5.4 Views and exports

`latest_company_arr` and `quarterly_company_arr` are defined in `gold_schema.py`. Latest ARR is one row per company by `observation_date`, then `article_id`. Quarterly ARR joins `dim_date` and keeps the latest observation in each company, year, and quarter. Both views omit null `company_id` and null `observation_date`. They do not sum `arr_usd`.

CSV exports under `data/30_gold/exports/`:

- `dim_company.csv`, `dim_date.csv`, `dim_article.csv`, `fact_arr_observation.csv`
- `latest_arr.csv`, `quarterly_arr.csv`
- `article_embeddings.csv`, `top_similar_articles.csv`
- `ai_articles_enriched.csv`

Exports are written to a temporary file and then replace the destination. The AI extract columns are `AI_EXPORT_COLUMNS` in `gold_schema.py`. Filter rules are FR-012.

### 5.5 Dead letters

`data/dlq/dead_letters.duckdb`, table `dead_letters`.

| Column | Type |
|---|---|
| phase | VARCHAR |
| dataset | VARCHAR |
| reason_code | VARCHAR |
| entity_id | VARCHAR |
| batch_id | VARCHAR |
| pipeline_id | VARCHAR |
| execution_date | DATE |
| recorded_at | TIMESTAMP |
| payload | VARCHAR |

Each job deletes and inserts only its own `phase` and `dataset` in one transaction. Callers receive the path, checksum, and count.

| Job | phase | dataset | reason_code |
|---|---|---|---|
| Article dimension | gold | dim_article | `AMBIGUOUS`, `UNMATCHED` |
| ARR observations | gold | fact_arr_observation | `MISSING_ARR`, `INVALID_ARR` |
| Embeddings | gold | article_embeddings | `INVALID_EMBEDDING` |

`dim_company` and `dim_date` write no dead-letter rows. The unresolved-name CSV is flattened from the `dim_article` payload. OpenLineage asset: `dlq.dead_letters`.

---

## 6. Processing modules

| Rule | Module | Result |
|---|---|---|
| Revenue to integer USD | `rules/revenue.py` `parse_revenue` | `RevenueParse`: original value, integer USD or null, currency, conversion rate, status, error |
| Publication date | `rules/dates.py` `coerce_date` | A `date`, or null. Status is `MISSING` or `INVALID`. Policy is FR-003. |
| Category and industry labels | `rules/categories.py` `DEFAULT_CATEGORY_MAPPING` | Normalized taxonomy value plus a mapped or unmapped status |
| Company match | `rules/companies.py` | Comparison key, then exact name, alias, slash consensus, and RapidFuzz. Status, method, score, and `company_id` |
| Age and size | `rules/enrichment.py` | `company_age`, `company_size`. Bands are `COMPANY_SIZE_BANDS` |
| Observation id and valid ARR | `rules/arr.py` | SHA-256 of `article_id`. Valid observations are status `VALID` and an integer amount |
| Embedding text and hash | `rules/embeddings.py` | 384-d vector checks, content hash |

Match thresholds default to 95 (accept) and 85 (review) on `run_gold_articles`. A score in the review band stays ambiguous and does not receive a company id. Thresholds are arguments on that job.

---

## 7. Semantic search

`find_similar_articles(warehouse_path, query_text, top_k=5, filters=None)` in `engines/similar_articles.py` is a read. It embeds the query with the pinned model, joins `article_embeddings` to `dim_article` and `dim_company`, applies `SimilarityFilters`, then orders with `array_cosine_similarity`. `find_similar_to_article(warehouse_path, article_id, top_k=5, filters=None)` uses the embedding stored for that article and excludes that article id. It does not call the model.

`SimilarityFilters` fields: `published_from`, `published_to` (both inclusive), `category`, `industry`, `company_name`, `minimum_arr_usd` (`arr_usd` greater than or equal), `company_size`, `ai_related`, and `arr_greater_than` (`arr_usd` strictly greater). When `ai_related` is true the SQL keeps a row when `category` or `industry` is `AI_ML`. Category and industry equality filters still apply on their own when `ai_related` is false.

The gold similar-article job writes `top_similar_articles` with DuckDB cosine similarity on the stored vectors, excluding the source article, rank 1 to 3. It runs after embeddings and before the AI export.

---

## 8. Airflow

DAG `yipitdata_pipeline`. Task groups `bronze`, `silver`, and `gold`. Schedule `@daily`, `catchup=False`, `max_active_runs=1`. Tasks return stats dictionaries. XCom is limited to that payload.

```text
bronze.ingest_articles          )
bronze.ingest_companies         )  may run together
bronze.ingest_conversion_rates  )
        |
        +-- silver.transform_companies          after ingest_companies
        |
        +-- silver.transform_articles           after articles, rates, and transform_companies
                    |
                    v
            gold.load_dim_company
                    |
            gold.load_dim_date
                    |
            gold.load_dim_article
                    |
            gold.load_arr_observations
                    |
            gold.generate_article_embeddings
                    |
            gold.load_top_similar_articles
                    |
            gold.export_ai_articles
```

Tasks that write the same DuckDB file are chained. Do not add a task that writes every dataset, and do not add a second pipeline DAG.

`find_similar_articles` is not a task.

---

## 9. Lineage assets

Declared in `lineage/lineage_config.py`:

`tech_news.csv`, `company_metadata.json`, `conversion_rates.json`, `bronze.articles`, `bronze.companies`, `bronze.conversion_rates`, `silver.articles`, `silver.companies`, `gold.dim_company`, `gold.dim_date`, `gold.dim_article`, `gold.fact_arr_observation`, `gold.latest_arr`, `gold.quarterly_arr`, `gold.article_embeddings`, `gold.top_similar_articles`, `gold.ai_articles_enriched`, `dlq.dead_letters`.

Marquez receives events when Compose is running and `AIRFLOW__OPENLINEAGE__TRANSPORT` is the Marquez HTTP endpoint (`http://marquez:5000`, path `api/v1/lineage`). Provider versions stay compatible with Airflow 3.4.0. Column-level lineage is not assumed for Pandas or DuckDB transforms.

---

## 10. Configuration

| Setting | Where |
|---|---|
| Airflow, Postgres, OpenLineage, host ports | `.env`, copied from `.env.sample`. Do not commit `.env`. |
| Currency factors | `conversion_rates.json` for the logical date |
| Category taxonomy | `DEFAULT_CATEGORY_MAPPING` in `rules/categories.py` |
| Company size bands | `COMPANY_SIZE_BANDS` in `rules/enrichment.py` |
| Match thresholds | `accept_threshold` and `review_threshold` on the article gold job |
| Embedding model and revision | `MODEL_NAME` and `MODEL_REVISION` in `rules/embeddings.py` |
| AI extract cutoff | FR-012 and `rules/ai_articles.py` |

There is no `config/settings.yaml` catalog. `config/airflow.cfg` is the Airflow config file.

---

## 11. Tests and CI

| Layer | Covers |
|---|---|
| Unit | Rules: revenue, dates, categories, matching, age, size, ARR identity, embedding checks |
| Contract | A job implementation returns stats and writes the agreed schema |
| Integration | Parquet bronze, DuckDB silver and gold, exports |
| Acceptance | Source examples and the required CSV shapes |

`.github/workflows/ci-cd.yml` runs on pull requests and pushes to `main`: Ruff, Pytest with coverage, Codacy. The Docker image is built on those events and pushed to Docker Hub only on a push to `main`.

---

## 12. Completion

The technical build is complete when:

1. Jobs return stats and paths.
2. Rules in `rules/` do not import Pandas or DuckDB.
3. The schemas in §5 are the tables and exports on disk.
4. `yipitdata_pipeline` runs the task order in §8.
5. Embeddings and `find_similar_articles` work against `warehouse.duckdb`.
6. OpenLineage assets are declared, and Marquez shows them when Compose is running.
7. Ruff, Pytest, and Codacy run in CI.
8. A second run with the same inputs does not duplicate business keys.

Functional completion is the acceptance list in `context/functional_requirements.md` §4.
