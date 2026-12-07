# YipitData – Data Engineering Pipeline Architecture

**Version:** 2.1  
**Architecture:** Airflow + Python + DuckDB + Parquet + Sentence Transformers  
**Data Lineage:** OpenLineage + Marquez  
**Code Quality:** Codacy  
**Deployment:** Docker / Local Environment

---

# 1. Architecture Overview

## 1.1 Objectives

Build a reproducible, idempotent data engineering pipeline that transforms technology news articles and company metadata into an analytical warehouse with ARR reporting and semantic search capabilities.

The architecture must support:

- Data ingestion and normalization.
- Revenue standardization and currency conversion.
- Company resolution and metadata enrichment.
- Historical ARR observations.
- Analytical warehouse modeling.
- Semantic embeddings and vector search.
- Data quality monitoring.
- Runtime data lineage.
- Automated code quality analysis.
- Incremental processing and historical backfills.

## 1.2 Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Orchestration | Apache Airflow 3 | Scheduling, retries, backfills, execution management |
| Processing | Python 3.11 | Business logic and transformations |
| Data manipulation | Pandas | Structured data processing |
| Analytical database | DuckDB | Warehouse and SQL analytics |
| Intermediate storage | Parquet | Bronze and Silver persistence |
| Embedding generation | Sentence Transformers | Semantic representation |
| Vector storage | DuckDB `FLOAT[384]` | Native vector persistence |
| Vector computation | NumPy / DuckDB SQL | Cosine similarity |
| Data lineage | OpenLineage | Runtime lineage metadata |
| Lineage backend | Marquez | Lineage event collection and visualization |
| Code quality | Codacy | Static analysis, maintainability, security |
| Testing | Pytest | Unit and integration testing |
| Formatting and linting | Ruff | Python code standards |
| Containerization | Docker | Reproducible execution |
| CI/CD | GitHub Actions | Automated validation and build |

## 1.3 Architectural Principles

1. Separate orchestration from business logic.
2. Preserve source data for traceability and reprocessing.
3. Use deterministic identifiers and transactional upserts.
4. Maintain explicit data quality controls.
5. Track runtime lineage through OpenLineage.
6. Enforce code quality through Codacy.
7. Keep analytical and semantic processing independently maintainable.
8. Avoid unnecessary distributed infrastructure for the current dataset size.

---

# 2. High-Level Architecture

```text
                     INPUT SOURCES
                           |
              +------------+------------+
              |                         |
         tech_news.csv          company_metadata.json
              |                         |
              +------------+------------+
                           |
                           v
                    APACHE AIRFLOW
                           |
                +----------+----------+
                |                     |
                v                     v
           DATA PIPELINE        OPENLINEAGE
                |                     |
                |                Lineage Events
                |                     |
                |                     v
                |                  MARQUEZ
                |              Lineage Backend
                |
                v
           BRONZE LAYER
          Raw Data / Parquet
                |
                v
          VALIDATION LAYER
                |
                v
           SILVER LAYER
        Standardization and
        Company Enrichment
                |
                v
            GOLD LAYER
                |
         +------+-------+
         |              |
         v              v
     WAREHOUSE       SEMANTIC
      DUCKDB          LAYER
         |              |
         |         Sentence Transformers
         |              |
         |              v
         |         Embeddings
         |              |
         |              v
         |         DuckDB Vectors
         |              |
         +------+-------+
                |
                v
          HYBRID SEARCH
        SQL + Vector Search
                |
                v
           DATA EXPORTS
                |
         +------+-------+
         |              |
         v              v
      CSV FILES    QUALITY REPORTS


       DEVELOPMENT AND CI/CD
                |
                v
          GITHUB REPOSITORY
                |
                v
          GITHUB ACTIONS
                |
         +------+-------+
         |              |
         v              v
       PYTEST         CODACY
     Unit Tests    Code Analysis
         |              |
         +------+-------+
                |
                v
         DOCKER BUILD
```

# 3. Job Contracts

## 3.1 Architectural Objective

Pipeline steps are jobs with a stable contract. An engine reads inputs, writes outputs, and returns stats. Callers, including Airflow, receive paths, counts, checksums, and failure counts. They do not receive rows or DataFrames.

Pandas is the current engine. A later engine implements the same job. It does not introduce a new container of rows.

Business rules such as revenue parsing, date parsing, and company matching stay ordinary functions on single values. The configured engine calls those functions. They are not part of bronze ingestion.

## 3.2 Ingest contract

`BronzeIngest.ingest` reads one source file and writes bronze Parquet.

The request carries the source path, dataset name, bronze path, reject path, and batch id.

The result carries:

- batch id
- source path and SHA-256 checksum
- ingestion timestamp
- bronze path
- reject path when malformed records were written, otherwise none
- record count and reject count

`run_bronze_articles_ingest` and `run_bronze_companies_ingest` each call the engine for one source file. The DAG is `yipitdata_pipeline`. Silver companies finish before silver articles.

A file that does not match its structural contract raises `SourceStructureError` and does not write that file's Parquet. A malformed record is written to the reject Parquet. Valid rows are still written to bronze.

## 3.3 Silver transform

`PandasArticleSilver.transform` reads bronze articles and upserts `articles` in `data/20_silver/silver.duckdb`. It does not read or write companies.

`PandasCompanySilver.transform` reads company bronze and upserts `companies` in that same database.

Each request carries that dataset's bronze path, the destination directory, the batch id, and `show_frames`. `show_frames` defaults to false. When it is true, the engine logs the full DataFrame after each block for that dataset. Regular loads leave it false. The flag does not add a DataFrame to the return value.

The result carries paths, SHA-256 checksums, and quality counts for that dataset. It does not carry rows.

`write_warehouse(path) -> stats` is not built yet.

## 3.4 Technology choice

| Capability | Current implementation | Later replacement, when approved |
|---|---|---|
| Ingest and processing | Pandas | Another engine implementing the same job |
| Analytical storage | DuckDB | Delta Lake, deferred |
| Table catalog | DuckDB file and OpenLineage dataset names | Unity Catalog, deferred with Delta Lake |
| File storage | Local filesystem | Object storage |
| Vector storage | DuckDB | A dedicated vector store |
| Lineage | OpenLineage | Another lineage implementation |

Replacing an engine means a new implementation of the job, contract tests, and a check that the Parquet output matches. SQL dialects, transactions, and distributed execution still differ between engines.

---

# 3. Data Architecture

The pipeline follows a simplified Medallion architecture.

## 3.1 Bronze Layer

**Purpose:** Preserve original source records.

Inputs:

- `tech_news.csv`
- `company_metadata.json`

Responsibilities:

- Read source files.
- Validate source availability.
- Capture source metadata.
- Calculate source checksums.
- Persist raw records without business transformations.
- Write malformed records to a reject Parquet and return the path and count.

Storage:

```text
data/
├── 00_raw/flat_files/
│   ├── tech_news/YYYY/MM/DD/tech_news.csv
│   └── company_metadata/YYYY/MM/DD/company_metadata.json
│
└── 10_bronze/
    ├── articles/YYYY/MM/DD/articles.parquet
    └── companies/YYYY/MM/DD/companies.parquet
```

Metadata:

- `source_file`
- `source_checksum`
- `ingested_at`
- `batch_id`

## 3.2 Silver Layer

**Purpose:** Standardize and enrich source records.

Transformations:

### Revenue normalization

- Parse revenue formats.
- Convert EUR, GBP, and JPY into USD.
- Calculate range midpoints.
- Preserve original values.
- Return NULL for missing, invalid, or undisclosed values.
- Track parsing status.

### Date normalization

- Parse `YYYY-MM-DD` first, then day-first mixed dates.
- Preserve the original value and the parse status.
- Year, quarter, and month belong on `dim_date`, not on silver articles.

### Category normalization

Map equivalent categories into a standardized taxonomy.

Example:

```text
Artificial Intelligence
Machine Learning
AI / ML
       |
       v
     AI_ML
```

### Company resolution and enrichment

The star schema joins bronze articles to bronze companies. That join resolves the company name, records the match, and copies industry, founding year, headquarters, employee count, public status, and ticker onto the article. It also calculates company age and size. Silver does not run this join. Silver articles keep the original `company_name`. Silver companies standardize the company dataset on its own, including `company_size_category` from `employee_count`.

Size bands live in `rules/enrichment.py` as `COMPANY_SIZE_BANDS` with inclusive `min_employees` and `max_employees` on each row (Small from 0, Medium `10,000–30,000`, Large `30,001` through `LARGE_BAND_UPPER`). Counts above that sentinel are implausible and leave `company_size_category` null. The star schema reuses the same `company_size()` helper when it joins articles to companies.

Silver is one DuckDB database, `data/20_silver/silver.duckdb`. Article rows live in `articles`. Company rows live in `companies`. A rerun upserts by `article_id` or `company_id`, so the file holds every execution date without a second copy of the same key. Query `SELECT * FROM articles` to read the whole article dataset. The article job and the company job must not write this file at the same time.

`show_frames` is a request flag. Regular loads pass false. A debug run passes true and the engine logs each block's DataFrame.

```text
data/20_silver/silver.duckdb
```

## 3.3 Gold Layer

**Purpose:** Produce analytical and application-ready datasets.

Contains:

- Dimensional warehouse tables.
- ARR fact tables.
- Analytical views.
- Article embeddings.
- Similarity relationships.
- CSV deliverables.

DuckDB is the primary analytical database and vector storage engine.

---

# 4. Data Warehouse Design

The warehouse follows a simplified dimensional model.

## 4.1 dim_company

**Grain:** One record per canonical company.

| Column | Description |
|---|---|
| company_id | Deterministic company identifier |
| company_name | Canonical name |
| industry | Industry |
| founded_year | Founding year |
| headquarters | Headquarters |
| employee_count | Employee count |
| is_public | Public company indicator |
| stock_ticker | Stock ticker |
| created_at | Creation timestamp |
| updated_at | Last update timestamp |

## 4.2 dim_article

**Grain:** One record per source article.

| Column | Description |
|---|---|
| article_id | Article identifier |
| company_id | Resolved company |
| title | Article title |
| summary | Article summary |
| url | Article URL |
| published_date | Normalized date |
| year | Publication year |
| quarter | Publication quarter |
| month | Publication month |
| category | Normalized category |
| original_category | Original category |
| original_revenue | Original revenue value |
| arr_usd | Normalized ARR |
| revenue_currency | Original currency |
| revenue_parse_status | Parsing status |
| company_match_status | Matching status |
| company_age | Company age |
| company_size_category | Company size |
| source_file | Source file |
| batch_id | Processing batch |
| processed_at | Processing timestamp |

## 4.3 fact_arr_observation

**Grain:** One valid ARR observation per article and company.

| Column | Description |
|---|---|
| observation_id | Deterministic observation identifier |
| article_id | Source article |
| company_id | Company |
| observation_date | Publication date |
| year | Observation year |
| quarter | Observation quarter |
| month | Observation month |
| arr_usd | Normalized ARR |
| original_revenue | Original revenue |
| original_currency | Original currency |
| conversion_rate | Applied conversion rate |
| created_at | Creation timestamp |

Invalid or missing ARR values do not generate fact records.

Articles remain available in `dim_article`.

The default load merges on `observation_id`. The same id and the same ARR fields leave the row, including `created_at`. Changed measurement columns are updated and `created_at` stays. A new id is inserted. An id absent from the current article dimension is kept. An explicit full refresh deletes the fact table and inserts the current frame. `dim_company`, `dim_date`, and `dim_article` stay delete-then-insert snapshots.

Articles that fail the valid-ARR rule are written to `dead_letters` with `phase = gold`, `dataset = fact_arr_observation`, and `reason_code` `MISSING_ARR` or `INVALID_ARR`. A kept historical observation is not a dead-letter row.

## 4.4 article_embeddings

**Grain:** One embedding per article and model version.

| Column | Description |
|---|---|
| article_id | Article identifier |
| model_name | Embedding model |
| model_version | Model version |
| embedding | FLOAT[384] vector |
| content_hash | Hash of embedding input |
| generated_at | Generation timestamp |

Recommended model:

`sentence-transformers/all-MiniLM-L6-v2`

`model_version` is the pinned revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, stored next to `MODEL_NAME` in `rules/embeddings.py`. It is not the sentence-transformers package version. A reused row keeps the stored `generated_at`. An invalid vector is omitted and written to `dead_letters` with `reason_code` `INVALID_EMBEDDING`.

The embedding input is:

```text
title + ". " + summary
```

DuckDB stores the vector natively as `FLOAT[384]`.

The combination of article ID and model version identifies an embedding record.

## 4.5 pipeline_batch

Operational metadata:

- `batch_id`
- `source_checksum`
- `processing_mode`
- `pipeline_version`
- `started_at`
- `completed_at`
- `status`
- `records_processed`
- `records_inserted`
- `records_updated`
- `records_rejected`

## 4.6 top_similar_articles

**Grain:** One recommendation for one source article. The source article is excluded. Rank is 1 to 3.

| Column | Description |
|---|---|
| source_article_id | Source article |
| rank | Rank from 1 to 3 |
| recommended_article_id | Recommended article |
| similarity_score | Cosine similarity |

The table lives in `data/30_gold/warehouse.duckdb`. The CSV is `data/30_gold/exports/top_similar_articles.csv`. The gold task runs after embeddings and before the AI export.

## 4.7 dead_letters

`data/dlq/dead_letters.duckdb`, table `dead_letters`, is outside the numbered medallion folders.

| Column | Description |
|---|---|
| phase | `bronze`, `silver`, or `gold` |
| dataset | Dataset the job was writing |
| reason_code | Stable code |
| entity_id | Business key, or null |
| batch_id | Batch identifier |
| pipeline_id | Pipeline run |
| execution_date | Logical date |
| recorded_at | Time the row was written |
| payload | JSON string with the original fields |

Each job deletes and inserts only its own `phase` and `dataset` in one transaction. This slice writes gold rows only: `dim_article` reasons `AMBIGUOUS` and `UNMATCHED`, `article_embeddings` reason `INVALID_EMBEDDING`, and `fact_arr_observation` reasons `MISSING_ARR` and `INVALID_ARR`. The article still lands in `dim_article`. Bronze reject Parquet stays under `data/10_bronze`. Silver does not write this table and still raises when a business key is missing. The FR-005 CSV is `data/dlq/exports/unresolved_company_names.csv`. OpenLineage asset: `dlq.dead_letters`.

---

# 5. ARR Analytical Views

## 5.1 Latest ARR

Select the latest observation by date, not the maximum ARR value.

```sql
CREATE OR REPLACE VIEW latest_company_arr AS

SELECT
    company_id,
    article_id,
    observation_date,
    arr_usd

FROM fact_arr_observation

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY company_id
    ORDER BY observation_date DESC, article_id DESC
) = 1;
```

## 5.2 Quarterly ARR

Select the latest observation for each company-quarter.

```sql
CREATE OR REPLACE VIEW quarterly_company_arr AS

SELECT
    company_id,
    year,
    quarter,
    observation_date,
    arr_usd

FROM fact_arr_observation

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY company_id, year, quarter
    ORDER BY observation_date DESC, article_id DESC
) = 1;
```

---

# 6. Semantic Search and Vector Architecture

## 6.1 Embedding Generation

Use Sentence Transformers to generate normalized 384-dimensional vectors.

Generate embeddings for all articles, not just AI-related articles.

## 6.2 Vector Storage

```sql
CREATE TABLE article_embeddings (
    article_id VARCHAR,
    model_name VARCHAR,
    model_version VARCHAR,
    embedding FLOAT[384],
    content_hash VARCHAR,
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (article_id, model_version)
);
```

This avoids introducing a separate vector database.

## 6.3 Similarity Search

DuckDB supports native cosine similarity:

```sql
SELECT
    article_id,
    array_cosine_similarity(
        embedding,
        ?::FLOAT[384]
    ) AS similarity

FROM article_embeddings

ORDER BY similarity DESC

LIMIT 5;
```

Python interface:

```python
def find_similar_articles(
    query_text: str,
    top_k: int = 5,
    filters: SimilarityFilters | None = None,
):
    ...
```

The function is a read. It embeds the query, joins `article_embeddings` to `dim_article` and `dim_company`, applies publication date, category, industry, company name, ARR threshold, and company size before ranking, then orders with DuckDB `array_cosine_similarity`. It returns the small ranked list. It is not a pipeline job.

## 6.4 Top Three Similar Articles

Calculate the article similarity matrix using normalized embeddings:

```python
similarity_matrix = embeddings @ embeddings.T
```

Exclude each article's own index and select the three highest-scoring remaining articles.

The gold job persists source id, rank, recommended id, and cosine score as `top_similar_articles`, using DuckDB `array_cosine_similarity` on the stored vectors.

## 6.5 Hybrid Search

Combine structured filtering with semantic ranking.

Supported filters:

- Publication date.
- Industry.
- Category.
- Minimum ARR.
- Company.
- Top K.

Apply SQL filters before ranking the eligible articles by cosine similarity.

For the current dataset, exact similarity calculation is sufficient. DuckDB VSS/HNSW can be evaluated later if scale or latency requirements justify it.

---

# 7. Airflow Orchestration

## 7.1 DAG

The live DAG is `yipitdata_pipeline`, with bronze, silver, and gold task groups. Each task writes one dataset. Silver companies finish before silver articles. Gold tasks run one after another. Do not add one task that writes every dataset.

Suggested execution sequence inside a dataset DAG:

```text
bronze_ingestion
      |
validate_sources
      |
normalize_articles
      |
resolve_companies
      |
enrich_articles
      |
validate_silver
      |
update_dim_company
      |
update_dim_article
      |
update_arr_observations
      |
generate_embeddings
      |
validate_embeddings
      |
calculate_similarity
      |
generate_exports
      |
final_data_quality
```

Keep business logic outside the DAG definitions.

Airflow tasks should invoke independently testable Python modules.

Avoid passing large DataFrames through XCom. Pass file references and execution metadata instead.

## 7.2 OpenLineage Integration

OpenLineage is integrated directly into Airflow through the official Airflow provider.

Responsibilities:

- Capture DAG and task execution events.
- Record execution identifiers and statuses.
- Capture task metadata.
- Track dataset inputs and outputs.
- Build relationships between pipeline stages.
- Provide historical lineage information.

### Components

| Component | Responsibility |
|---|---|
| Airflow | Executes DAGs and tasks |
| OpenLineage provider | Extracts Airflow execution metadata |
| OpenLineage client | Serializes and sends lineage events |
| Marquez | Receives, stores, and visualizes lineage |

### Installation

Add the compatible provider package:

```text
apache-airflow-providers-openlineage
```

The exact provider version must be selected based on compatibility with the chosen Airflow release.

Install it using the Airflow constraints approach to avoid dependency conflicts.

### Configuration

Configure the OpenLineage transport through Airflow environment variables.

Example using Marquez:

```yaml
environment:
  AIRFLOW__OPENLINEAGE__TRANSPORT: >
    {"type":"http",
     "url":"http://marquez:5000",
     "endpoint":"api/v1/lineage"}
```

The actual Marquez service endpoint and networking must match the Docker Compose configuration.

Marquez shows lineage only when the pipeline runs in Compose with `AIRFLOW__OPENLINEAGE__TRANSPORT` set to that HTTP endpoint. A local pytest run does not send events unless a test builds one run event from a task's declared inlet and outlet assets and hands it to a local transport. Delta Lake and Unity Catalog stay deferred and are not a second catalog beside Marquez.

### Dataset Lineage

The pipeline should explicitly define its logical data dependencies.

Example:

```text
tech_news.csv
      |
      v
articles_bronze
      |
      v
articles_silver
      |
      v
dim_article
      |
      +----------------+
      |                |
      v                v
fact_arr_observation  article_embeddings
      |                |
      +--------+-------+
               |
               v
          CSV EXPORTS
```

Airflow's OpenLineage provider automatically captures execution metadata, but custom Python tasks may need explicit dataset declarations, custom extractors, or manual lineage instrumentation to expose their actual reads and writes.

For this pipeline, define logical datasets for:

- Source CSV and JSON files.
- Bronze Parquet datasets.
- Silver Parquet datasets.
- DuckDB warehouse tables.
- Embedding tables.
- Final CSV exports.

This makes the lineage graph useful beyond merely showing task execution dependencies.

### Lineage scope

OpenLineage should capture:

1. Job-level metadata: DAG and task information.
2. Run-level metadata: execution identifiers, timing, and status.
3. Dataset-level metadata: logical input and output datasets.
4. Schema metadata where available.
5. Processing relationships between source and target datasets.

Column-level lineage is not assumed to be automatically available for arbitrary Pandas and DuckDB transformations. It can be added through custom instrumentation if needed.

---

# 8. Idempotency and Incremental Processing

Idempotency is enforced by the transformation and storage layers, not by Airflow itself.

## 8.1 Deterministic Identifiers

| Entity | Identifier |
|---|---|
| Company | Hash of normalized canonical name |
| Article | Stable source article ID |
| ARR observation | Hash of article ID + company ID |
| Embedding | Article ID + model version |

## 8.2 Upserts

Use DuckDB staging tables and transactional upserts.

Avoid using batch IDs as business identifiers.

## 8.3 Embedding Idempotency

Calculate a content hash from the title and summary.

Regenerate embeddings only when:

- The source content changes.
- The embedding model changes.

## 8.4 Processing Modes

| Mode | Responsibility |
|---|---|
| Incremental | Process new or changed records |
| Backfill | Reprocess a historical range |
| Full refresh | Rebuild derived datasets |

Use both publication and ingestion timestamps to handle late-arriving articles.

## 8.5 Database Concurrency

DuckDB is an embedded database.

Use one coordinated writer for the shared database file. Sequence or coordinate Airflow tasks that write to the same DuckDB database.

---

# 9. Data Quality and Observability

Metrics:

- Total articles.
- Valid and invalid dates.
- Valid, invalid, and missing ARR.
- Matched and unmatched companies.
- Ambiguous company matches.
- Duplicate records.
- Generated embeddings.
- Invalid embeddings.
- Similarity relationships.

Validation rules:

- Unique article and company IDs.
- Unique ARR observation IDs.
- Valid ARR facts.
- Resolved foreign keys.
- Exactly 384 embedding dimensions.
- Finite embedding values.
- Valid similarity references.
- No self-similarity.
- Correct AI export filters.
- Idempotent reruns.

Invalid records must be quarantined with an explicit reason.

---

# 10. Code Quality and CI/CD

## 10.1 Codacy

Codacy is retained as a first-class code quality platform.

Responsibilities:

- Static code analysis.
- Code maintainability.
- Code complexity.
- Security and error-proneness detection.
- Code duplication.
- Coverage reporting.
- Pull request quality checks.

### Integration

Connect the GitHub repository to Codacy.

Codacy should analyze:

- Python source code.
- Airflow DAGs.
- Tests.
- Configuration files where supported.
- Dockerfiles where supported.

Configure quality gates for pull requests.

Recommended checks:

| Check | Purpose |
|---|---|
| Static analysis | Identify code issues |
| Security analysis | Detect potential vulnerabilities |
| Code duplication | Prevent unnecessary duplication |
| Complexity | Identify difficult-to-maintain functions |
| Coverage | Track test coverage |
| Quality gate | Prevent merging when configured standards fail |

Codacy complements Ruff and Pytest rather than replacing them.

## 10.2 GitHub Actions

Recommended workflow:

```text
Push / Pull Request
        |
        v
Install Dependencies
        |
        v
Ruff Check
        |
        v
Pytest
        |
        v
Coverage Validation
        |
        v
Codacy Analysis / Quality Gate
        |
        v
Docker Build
        |
        v
      Success
```

Codacy can also integrate directly with GitHub and report analysis and quality-gate status on pull requests.

The exact CI arrangement should avoid running redundant analyses unnecessarily. GitHub Actions handles execution and build validation; Codacy provides centralized code quality reporting and quality gates.

---

# 11. Repository Structure

```text
yipitdata-arr-pipeline/
│
├── config/
│   ├── settings.yaml
│   └── category_mapping.yaml
│
├── data/
│   ├── input/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── quality/
│
├── dags/
│   └── yipitdata_pipeline.py
│
├── src/
│   └── yipitdata/
│       ├── ingestion/
│       ├── cleaning/
│       ├── enrichment/
│       ├── transformations/
│       ├── warehouse/
│       ├── semantic/
│       ├── quality/
│       └── lineage/
│
├── tests/
│   ├── unit/
│   └── integration/
│
├── docs/
│   └── architecture.md
│
├── scripts/
│   └── run_pipeline.py
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── requirements.txt
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
└── README.md
```

The `lineage/` module is responsible for any custom OpenLineage instrumentation needed by the Python/DuckDB tasks.

---

# 12. Testing Strategy

## Unit Tests

- Revenue parsing.
- Currency conversion.
- Date normalization.
- Category mapping.
- Company resolution.
- Company enrichment.
- Embedding generation.
- Similarity calculations.

## Integration Tests

- Source ingestion.
- Parquet persistence.
- DuckDB warehouse operations.
- Transactional upserts.
- ARR analytical views.
- Embedding persistence.
- SQL vector search.
- Hybrid search.
- CSV exports.

## Lineage Tests

- Verify Airflow emits OpenLineage events.
- Verify events reach Marquez.
- Verify DAG and task execution metadata.
- Verify declared datasets appear in lineage.
- Verify dataset input/output relationships.

## Idempotency Tests

Run the same pipeline twice and verify:

- No duplicate records.
- No unnecessary embedding regeneration.
- Stable analytical results.
- Correct update behavior when source content changes.

---

# 13. Deployment Architecture

Use Docker Compose to run the local environment.

Suggested services:

| Service | Responsibility |
|---|---|
| Airflow | DAG scheduling and execution |
| Marquez | OpenLineage backend |
| DuckDB | Embedded analytical database |
| Local filesystem / Docker volumes | Persistent data storage |

DuckDB does not need a separate network service. The Airflow execution environment accesses the database file through a persistent shared volume.

Marquez is a separate service because it receives and stores lineage events.

Persistent volumes should include:

- Airflow logs and metadata.
- DuckDB database.
- Input data.
- Bronze and Silver Parquet files.
- CSV exports.
- Quality reports.
- Marquez metadata storage.

The embedding model should be cached to avoid unnecessary downloads.

---

# 14. Scalability and Future Evolution

| Current Component | Future Evolution |
|---|---|
| Pandas | PySpark |
| DuckDB | Delta Lake, then a cloud warehouse. Unity Catalog stays deferred with Delta |
| Local Parquet | S3 / ADLS |
| Local Airflow | Managed Airflow |
| DuckDB vectors | FAISS / Qdrant / Milvus |
| Local Docker | Kubernetes |
| Codacy | Retain as centralized quality platform |
| OpenLineage | Retain as cross-platform lineage standard |

The current architecture is intentionally lightweight but retains enterprise-relevant practices for code quality, lineage, observability, and data governance.

---

# 15. Final Architecture Decisions

The selected architecture is:

**Airflow + Python/Pandas + Parquet + DuckDB + Sentence Transformers + NumPy + OpenLineage + Marquez + Codacy.**

Responsibilities are clearly separated:

| Concern | Responsible Component |
|---|---|
| Orchestration | Airflow |
| Transformation | Python / Pandas |
| Intermediate persistence | Parquet |
| Analytical warehouse | DuckDB |
| Vector storage | DuckDB |
| Embedding generation | Sentence Transformers |
| Vector similarity | DuckDB / NumPy |
| Runtime lineage | OpenLineage |
| Lineage backend and visualization | Marquez |
| Code quality and static analysis | Codacy |
| Unit and integration testing | Pytest |
| Linting and formatting | Ruff |
| CI/CD | GitHub Actions |
| Containerization | Docker |

**Key architectural principle:**

> Airflow orchestrates pipeline execution, OpenLineage captures data movement and execution lineage, Codacy enforces code quality, and the Python/DuckDB processing layers enforce data correctness, idempotency, and analytical consistency.