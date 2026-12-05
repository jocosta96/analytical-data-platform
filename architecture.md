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

# 3. Hexagonal Architecture and Data Platform Core Library

## 3.1 Architectural Objective

The solution introduces a reusable Data Platform Core Library based on Hexagonal Architecture (Ports and Adapters).

The primary objective is to decouple business logic and pipeline orchestration from specific data processing engines, storage technologies, and analytical databases.

This enables future technology migrations without requiring substantial changes to business rules or application workflows.

Examples of supported migration scenarios:

- Pandas to Apache Spark.
- DuckDB to Delta Lake.
- Local filesystem to Amazon S3.
- Local vector storage to a dedicated vector database.
- OpenLineage to another lineage implementation, if required.

The architecture follows dependency inversion: application and domain logic depend on interfaces, while technology-specific implementations are provided through adapters.

## 3.2 Architectural Layers

| Layer | Responsibility |
|---|---|
| Domain | Business entities, value objects, validation rules, and domain services |
| Application | Pipeline use cases and application workflows |
| Ports | Contracts defining required processing, storage, repository, and lineage capabilities |
| Adapters | Concrete implementations of the ports using specific technologies |
| Infrastructure | Runtime configuration, dependency injection, orchestration, and external integrations |

### Domain Layer

Contains technology-independent business logic.

Examples:

- Revenue parsing.
- Currency conversion.
- Company resolution.
- Category normalization.
- ARR calculation rules.
- Article validation.
- Company size classification.

The domain layer must not import Pandas, PySpark, DuckDB, Delta Lake, or Airflow.

### Application Layer

Coordinates business use cases through domain services and interfaces.

Examples:

- Ingest articles.
- Normalize source records.
- Enrich companies.
- Update warehouse observations.
- Generate embeddings.
- Execute semantic searches.
- Generate analytical exports.

Application services must depend on ports rather than concrete adapters.

### Ports Layer

Defines interfaces for infrastructure capabilities.

Examples:

- DataProcessor.
- DataReader.
- DataWriter.
- WarehouseRepository.
- VectorRepository.
- FileStorage.
- LineageTracker.

Ports describe the operations required by the application without specifying their implementation.

### Adapters Layer

Contains technology-specific implementations.

Processing adapters:

- PandasProcessor.
- SparkProcessor.

Warehouse adapters:

- DuckDBRepository.
- DeltaRepository.

Storage adapters:

- LocalFileStorage.
- S3FileStorage.

Vector adapters:

- DuckDBVectorRepository.
- NumPyVectorRepository.

Lineage adapters:

- OpenLineageTracker.

Adapters are replaceable implementations of the corresponding ports.

## 3.3 Dependency Injection

The application uses dependency injection to select concrete implementations at runtime.

Example configuration:

```yaml
platform:
  processing_engine: pandas
  warehouse: duckdb
  storage: local
  vector_store: duckdb
  lineage: openlineage
```

The dependency container resolves the configured implementations and injects them into application services.

Changing the processing engine or warehouse should primarily require:

1. Implementing the corresponding adapter.
2. Validating compatibility with the port contract.
3. Updating configuration.
4. Running the integration and regression test suites.

## 3.4 Technology Migration Strategy

The architecture intentionally separates business rules from execution engines and persistence technologies.

| Capability | Current Implementation | Alternative |
|---|---|---|
| Processing | Pandas | Apache Spark |
| Analytical storage | DuckDB | Delta Lake |
| File storage | Local filesystem | Amazon S3 |
| Vector storage | DuckDB | Qdrant / Milvus |
| Lineage | OpenLineage | Alternative lineage adapter |

Technology migration must not change domain-level business rules.

However, adapters may require different implementations for execution semantics, transaction management, SQL dialects, schema evolution, and distributed processing.

The architecture does not assume that all technologies provide identical capabilities.

## 3.5 Interface Design Principles

Interfaces must be defined around application requirements rather than attempting to reproduce the complete APIs of underlying technologies.

The design should prioritize:

- Small and focused interfaces.
- Explicit input and output contracts.
- Technology-independent domain models.
- Consistent error handling.
- Explicit transaction boundaries.
- Schema and data validation.
- Integration tests for every adapter.
- Capability-specific interfaces when implementations differ.

Engine-specific objects such as Pandas DataFrames and Spark DataFrames should remain inside processing adapters and application boundaries where their use is necessary.

The domain layer must not depend on these objects.

## 3.6 Testing Strategy

Each adapter must implement the same behavioral contract.

A shared contract test suite should validate:

- Reading datasets.
- Writing datasets.
- Upsert behavior.
- Duplicate handling.
- Transaction consistency where supported.
- Schema compatibility.
- Error handling.
- Data type preservation.

The same tests should run against DuckDB and future Delta Lake implementations where the corresponding capabilities are supported.

This reduces migration risk and ensures that replacing an adapter does not silently change pipeline behavior.

## 3.7 Architectural Principle

The Data Platform Core Library provides a technology-independent foundation for data processing and persistence.

The pipeline depends on stable interfaces, while technology-specific implementations remain isolated behind adapters.

This enables incremental platform evolution without coupling business logic to individual data engineering frameworks.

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

Storage:

```text
data/
├── input/
│   ├── tech_news.csv
│   └── company_metadata.json
│
└── bronze/
    ├── articles.parquet
    └── companies.parquet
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

- Normalize source dates.
- Handle ambiguous numeric dates through an explicit policy.
- Derive year, quarter, and month.
- Preserve original values and parsing status.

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

### Company resolution

Matching sequence:

1. Exact canonical name.
2. Explicit aliases.
3. Fuzzy matching with RapidFuzz.
4. Unmatched or ambiguous classification.

Uncertain matches must not be silently accepted.

Generate:

- `unmatched_companies.csv`
- `ambiguous_company_matches.csv`

### Company enrichment

Enrich records with:

- Industry.
- Founded year.
- Headquarters.
- Employee count.
- Public/private status.
- Stock ticker.

Calculate company age and size category.

Size categories:

| Employee Count | Classification |
|---|---|
| < 10,000 | Small |
| 10,000–30,000 | Medium |
| > 30,000 | Large |

Silver persistence:

```text
data/silver/
├── articles_enriched.parquet
└── companies_enriched.parquet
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
    top_k: int = 5
):
    ...
```

## 6.4 Top Three Similar Articles

Calculate the article similarity matrix using normalized embeddings:

```python
similarity_matrix = embeddings @ embeddings.T
```

Exclude each article's own index and select the three highest-scoring remaining articles.

Persist the resulting IDs as `top_similar_articles`.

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

DAG name:

`yipitdata_arr_pipeline`

Suggested execution sequence:

```text
ingest_sources
      |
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
│   └── yipitdata_arr_pipeline.py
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
| DuckDB | Cloud analytical warehouse |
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