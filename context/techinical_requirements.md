# Technical Requirements Guide
## YipitData Data Engineering Pipeline

**Version:** 1.0  
**Status:** Proposed  
**Purpose:** Define the technical architecture, implementation standards, technology choices, interfaces, data structures, and operational requirements.

---

## 1. Technical Overview

### 1.1 Architecture Objectives

The technical solution must provide:

- Modular and reusable data processing components.
- Separation between business logic and infrastructure.
- A consistent data processing interface.
- Replaceable processing engines and storage technologies.
- Reliable and idempotent pipeline execution.
- Structured analytical storage.
- Semantic search capabilities.
- Data lineage and observability.
- Automated code quality and testing.

### 1.2 Selected Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Orchestration | Apache Airflow 3.4.0 | Pipeline scheduling and execution |
| Programming Language | Python 3.11 | Application and transformation logic |
| Initial Processing Engine | Pandas | Local data transformations |
| File Format | Parquet | Intermediate and analytical datasets |
| Analytical Database | DuckDB | Warehouse and SQL analytics |
| Embedding Framework | Sentence Transformers | Semantic embedding generation |
| Numerical Processing | NumPy | Vector similarity calculations |
| Data Lineage | OpenLineage | Dataset and execution lineage |
| Lineage Backend | Marquez | Lineage storage and visualization |
| Code Quality | Codacy | Static analysis and quality gates |
| Linting | Ruff | Python linting and formatting |
| Testing | Pytest | Unit, integration, and contract tests |
| CI/CD | GitHub Actions | Automated validation and build |
| Containerization | Docker | Reproducible execution environment |

### 1.3 Architectural Decision: Local Processing

The assignment contains approximately 750 articles.

For this volume, Pandas and DuckDB provide sufficient processing and analytical capabilities.

Apache Spark and Delta Lake are intentionally excluded from the initial implementation.

However, the architecture must provide abstraction boundaries that allow these technologies to be introduced later without rewriting the business rules.

---

## 2. High-Level Architecture

The platform will follow three architectural principles:

1. Medallion Architecture for data organization.
2. Hexagonal Architecture for application modularity.
3. Dependency Injection for infrastructure selection.

### 2.1 Medallion Architecture

**Bronze Layer**

Responsibilities:

- Persist original source data.
- Preserve source values.
- Record ingestion metadata.
- Maintain source checksums.
- Support reproducible processing.

Format: Parquet.

**Silver Layer**

Responsibilities:

- Revenue normalization.
- Date normalization.
- Category standardization.
- Company resolution.
- Company enrichment.
- Data quality validation.

Format: Parquet.

**Gold Layer**

Responsibilities:

- Analytical data models.
- ARR observations.
- Latest ARR views.
- Quarterly ARR views.
- Article embeddings.
- Similarity relationships.
- CSV exports.

Technology: DuckDB and CSV.

### 2.2 Logical Data Flow

```text
tech_news.csv
       |
       v
company_metadata.json
       |
       v
+-----------------------+
|     Airflow DAG       |
+-----------------------+
       |
       v
+-----------------------+
|   Bronze Ingestion    |
|   Raw Parquet         |
+-----------------------+
       |
       v
+-----------------------+
|  Silver Processing   |
|  Pandas Adapters      |
|  Revenue Parsing      |
|  Date Normalization   |
|  Company Resolution   |
|  Company Enrichment   |
+-----------------------+
       |
       v
+-----------------------+
|    Gold Warehouse    |
|       DuckDB          |
|  Dimensions / Facts   |
|  Analytical Views     |
+-----------------------+
       |
       +----------------------+
       |                      |
       v                      v
+----------------+    +------------------+
| Embedding      |    | CSV Exports      |
| Generation     |    | Analytical Data  |
+----------------+    +------------------+
       |
       v
+-----------------------+
| Semantic Search       |
| Similarity Analysis   |
+-----------------------+
```

OpenLineage will capture execution and dataset lineage across the pipeline.

Marquez will provide the lineage backend and visualization.

---

## 3. Hexagonal Architecture — Data Platform Core Library

### 3.1 Objective

Implement a reusable Python library called:

`data_platform_core`

The library must isolate business logic from external technologies and provide interfaces for replacing infrastructure components.

The initial implementation will use:

- Pandas for data processing.
- DuckDB for analytical storage.
- Local filesystem for data persistence.

Future implementations may replace these technologies with:

- Spark for distributed processing.
- Delta Lake for analytical storage.
- S3 for object storage.
- Qdrant or another vector database for vector search.

### 3.2 Architectural Layers

**Domain Layer**

Contains business entities, value objects, and domain rules.

Suggested components:

```text
domain/
├── entities/
│   ├── article.py
│   ├── company.py
│   └── arr_observation.py
├── value_objects/
│   ├── revenue.py
│   ├── date_range.py
│   └── embedding.py
└── services/
    ├── revenue_parser.py
    ├── company_matcher.py
    └── category_normalizer.py
```

Responsibilities:

- Define business concepts.
- Implement business validation.
- Normalize business values.
- Avoid direct dependencies on Pandas, Spark, DuckDB, or Delta Lake.

**Application Layer**

Contains application use cases.

```text
application/
├── use_cases/
│   ├── ingest_articles.py
│   ├── normalize_articles.py
│   ├── enrich_companies.py
│   ├── update_arr_observations.py
│   ├── generate_embeddings.py
│   └── export_ai_articles.py
└── services/
    ├── pipeline_service.py
    └── similarity_service.py
```

Responsibilities:

- Coordinate domain operations.
- Execute processing workflows.
- Use interfaces defined by the ports layer.
- Avoid direct infrastructure dependencies.

**Ports Layer**

Defines the contracts between the application and external implementations.

```text
ports/
├── data_processor.py
├── data_reader.py
├── data_writer.py
├── warehouse_repository.py
├── vector_repository.py
├── file_storage.py
└── lineage_tracker.py
```

**Adapters Layer**

Contains concrete implementations of the ports.

```text
adapters/
├── processing/
│   ├── pandas_processor.py
│   └── spark_processor.py
├── warehouse/
│   ├── duckdb_repository.py
│   └── delta_repository.py
├── storage/
│   ├── local_storage.py
│   └── s3_storage.py
├── vector/
│   ├── duckdb_vector_repository.py
│   └── numpy_vector_repository.py
└── lineage/
    └── openlineage_tracker.py
```

Future adapters should implement the same application-facing contracts.

**Infrastructure and Configuration**

```text
infrastructure/
├── dependency_container.py
├── configuration.py
└── logging.py
```

Responsibilities:

- Load configuration.
- Resolve concrete adapter implementations.
- Inject dependencies into application services.
- Configure logging and runtime behavior.

### 3.3 Interface Requirements

The library must expose interfaces rather than requiring application code to depend directly on concrete technologies.

Example processing interface:

```python
from abc import ABC, abstractmethod


class DataProcessor(ABC):

    @abstractmethod
    def read(self, source: str):
        pass

    @abstractmethod
    def filter(self, data, conditions):
        pass

    @abstractmethod
    def join(self, left, right, conditions):
        pass

    @abstractmethod
    def write(self, data, destination: str):
        pass
```

Example warehouse interface:

```python
from abc import ABC, abstractmethod


class WarehouseRepository(ABC):

    @abstractmethod
    def upsert(self, table: str, data, keys: list[str]):
        pass

    @abstractmethod
    def read(self, table: str):
        pass

    @abstractmethod
    def transaction(self):
        pass
```

Example lineage interface:

```python
from abc import ABC, abstractmethod


class LineageTracker(ABC):

    @abstractmethod
    def start_run(self, run_id: str):
        pass

    @abstractmethod
    def record_input(self, dataset: str):
        pass

    @abstractmethod
    def record_output(self, dataset: str):
        pass

    @abstractmethod
    def complete_run(self, status: str):
        pass
```

These are initial interface examples. Their final signatures should be designed around actual application use cases.

Avoid creating an abstraction that attempts to reproduce every Pandas or Spark operation.

The goal is to abstract the operations required by the application, not to create a universal DataFrame framework.

Database-specific SQL and transaction behavior should remain encapsulated within the relevant adapter.

### 3.4 Dependency Injection

The application must select concrete implementations through configuration.

Initial configuration:

```yaml
platform:
  processing_engine: pandas
  warehouse: duckdb
  storage: local
  vector_store: duckdb
  lineage: openlineage
```

Possible future configuration:

```yaml
platform:
  processing_engine: spark
  warehouse: delta
  storage: s3
  vector_store: qdrant
  lineage: openlineage
```

A dependency container will resolve these configurations and instantiate the appropriate adapters.

Changing a technology should primarily require:

1. Implementing or selecting the new adapter.
2. Updating configuration.
3. Running adapter contract tests.
4. Running application integration tests.

This design reduces migration impact but does not eliminate differences in SQL dialects, execution semantics, transaction behavior, or distributed processing.

---

## 4. Repository Structure

Suggested project structure:

```text
yipitdata-pipeline/
│
├── dags/
│   └── yipitdata_pipeline.py
│
├── data_platform_core/
│   ├── domain/
│   ├── application/
│   ├── ports/
│   ├── adapters/
│   └── infrastructure/
│
├── semantic/
│   ├── embedding_service.py
│   ├── vector_index.py
│   └── search_service.py
│
├── lineage/
│   └── lineage_config.py
│
├── config/
│   ├── settings.yaml
│   └── category_mapping.yaml
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── exports/
│
├── sql/
│   ├── schemas/
│   ├── views/
│   └── queries/
│
├── tests/
│   ├── unit/
│   ├── integration/
│   ├── contract/
│   └── fixtures/
│
├── docs/
│   ├── architecture.md
│   ├── functional_requirements.md
│   └── technical_requirements.md
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

---

## 5. Data Storage Requirements

### 5.1 File Storage

The platform must use Parquet for intermediate datasets.

Suggested structure:

```text
data/
├── raw/
│   ├── tech_news.csv
│   └── company_metadata.json
│
├── bronze/
│   ├── articles/
│   └── companies/
│
├── silver/
│   ├── articles/
│   └── companies/
│
└── gold/
    ├── warehouse.duckdb
    └── exports/
```

Raw files must remain immutable during normal processing.

### 5.2 Warehouse Data Model

The Gold layer must contain the following tables.

**dim_company**

One record per canonical company.

| Column | Type |
|---|---|
| company_id | VARCHAR |
| company_name | VARCHAR |
| industry | VARCHAR |
| founded_year | INTEGER |
| headquarters | VARCHAR |
| employee_count | INTEGER |
| is_public | BOOLEAN |
| stock_ticker | VARCHAR |

`company_id` must be deterministic and derived from a stable canonical company identifier.

**dim_article**

One record per source article.

| Column | Type |
|---|---|
| article_id | VARCHAR |
| company_id | VARCHAR |
| title | VARCHAR |
| summary | VARCHAR |
| url | VARCHAR |
| published_date | DATE |
| publication_year | INTEGER |
| publication_quarter | INTEGER |
| publication_month | INTEGER |
| category | VARCHAR |
| original_category | VARCHAR |
| original_revenue | VARCHAR |
| arr_usd | BIGINT |
| revenue_currency | VARCHAR |
| revenue_parse_status | VARCHAR |
| company_match_status | VARCHAR |
| company_age | INTEGER |
| company_size_category | VARCHAR |
| source_file | VARCHAR |
| batch_id | VARCHAR |
| processed_at | TIMESTAMP |

Articles with missing or invalid ARR must remain in this table.

**fact_arr_observation**

One record per valid article ARR observation.

| Column | Type |
|---|---|
| observation_id | VARCHAR |
| company_id | VARCHAR |
| article_id | VARCHAR |
| observation_date | DATE |
| publication_year | INTEGER |
| publication_quarter | INTEGER |
| arr_usd | BIGINT |
| original_revenue | VARCHAR |
| original_currency | VARCHAR |
| conversion_rate | DECIMAL |
| batch_id | VARCHAR |
| created_at | TIMESTAMP |

The observation identifier must be deterministic.

**article_embeddings**

One record per article and embedding model version.

| Column | Type |
|---|---|
| article_id | VARCHAR |
| model_name | VARCHAR |
| model_version | VARCHAR |
| embedding_dimension | INTEGER |
| embedding | FLOAT[384] |
| content_hash | VARCHAR |
| generated_at | TIMESTAMP |

Use DuckDB's array representation for the 384-dimensional embedding.

Do not create 384 separate database columns.

**pipeline_batch**

Optional operational table for execution tracking.

| Column | Type |
|---|---|
| batch_id | VARCHAR |
| source_checksum | VARCHAR |
| pipeline_version | VARCHAR |
| processing_mode | VARCHAR |
| started_at | TIMESTAMP |
| completed_at | TIMESTAMP |
| status | VARCHAR |
| records_processed | INTEGER |
| records_inserted | INTEGER |
| records_updated | INTEGER |
| records_rejected | INTEGER |

### 5.3 Analytical Views

**Latest ARR**

Select the most recent observation per company.

```sql
SELECT
    company_id,
    arr_usd,
    observation_date,
    article_id
FROM fact_arr_observation
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY company_id
    ORDER BY observation_date DESC, article_id DESC
) = 1;
```

**Quarterly ARR**

Select the most recent observation for each company and calendar quarter.

```sql
SELECT
    company_id,
    publication_year,
    publication_quarter,
    arr_usd,
    observation_date,
    article_id
FROM fact_arr_observation
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
        company_id,
        publication_year,
        publication_quarter
    ORDER BY
        observation_date DESC,
        article_id DESC
) = 1;
```

These views must not sum ARR observations.

---

## 6. Data Processing Requirements

### 6.1 Revenue Parser

Implement a dedicated revenue parser in the domain layer.

The parser must:

- Support currency symbols and currency codes.
- Support B, M, and K suffixes.
- Support full numeric values.
- Support revenue ranges.
- Apply configured currency conversion rates.
- Return normalized integer values.
- Return parsing status and error information.

The parser must return a structured result rather than only a numeric value.

Example:

```python
{
    "original_value": "€2.1B",
    "normalized_value": 2310000000,
    "currency": "EUR",
    "conversion_rate": 1.1,
    "status": "VALID",
    "error": None
}
```

### 6.2 Date Parser

Implement a dedicated date parser.

Requirements:

- Support configured date formats.
- Normalize to Python `date` objects.
- Preserve the original value.
- Return a validation status.
- Reject ambiguous values unless the configured format policy resolves them.

### 6.3 Company Matcher

Use:

- Exact normalized name matching.
- Explicit aliases.
- RapidFuzz for fuzzy matching.

Matching thresholds must be configurable.

The matching output must contain:

- Canonical company identifier.
- Matching method.
- Similarity score.
- Matching status.

### 6.4 Data Quality

Implement reusable validation components.

Examples:

- Required column validation.
- Data type validation.
- Null checks.
- Revenue parsing validation.
- Date validation.
- Company resolution validation.
- Primary key uniqueness.
- Referential integrity.
- ARR fact consistency.

Validation must distinguish between:

- Pipeline-blocking errors.
- Record-level errors.
- Warnings.

---

## 7. Semantic Search Requirements

### 7.1 Embedding Model

Default model:

`sentence-transformers/all-MiniLM-L6-v2`

Expected embedding dimension: 384.

Input text:

`title + ". " + summary`

Embeddings must be normalized and stored as float32-compatible vectors.

### 7.2 Embedding Lifecycle

Before generating an embedding:

1. Calculate a content hash from title and summary.
2. Compare it with the stored hash.
3. Check the model version.
4. Reuse the existing embedding when both are unchanged.
5. Regenerate when content or model version changes.

### 7.3 Similarity Search

Use cosine similarity.

DuckDB supports array operations that can be used to calculate similarity:

```sql
SELECT
    article_id,
    array_cosine_similarity(
        embedding,
        ?::FLOAT[384]
    ) AS similarity
FROM article_embeddings
ORDER BY similarity DESC
LIMIT ?;
```

The exact query must be validated against the selected DuckDB version and embedding representation.

For the initial dataset, exact similarity calculations using NumPy or DuckDB are sufficient.

An approximate nearest-neighbor index is not required.

### 7.4 Top Similar Articles

For each article:

1. Calculate similarities against other article embeddings.
2. Exclude the article itself.
3. Rank by similarity.
4. Select the top three.
5. Persist article identifiers and scores.

---

## 8. Airflow Orchestration Requirements

### 8.1 DAG Design

Create one DAG:

`yipitdata_arr_pipeline`

The DAG must orchestrate application use cases rather than contain business logic.

Suggested TaskGroups:

- `ingestion`
- `transformation`
- `warehouse`
- `semantic`
- `exports`

### 8.2 Task Sequence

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

### 8.3 Airflow Implementation Rules

- Keep the DAG definition lightweight.
- Delegate business logic to `data_platform_core`.
- Use XCom only for small metadata and references.
- Do not pass Pandas DataFrames through XCom.
- Make tasks safe to retry.
- Use deterministic identifiers.
- Record execution and batch metadata.
- Use explicit task dependencies.

### 8.4 Processing Modes

The application should support:

| Mode | Description |
|---|---|
| FULL_REFRESH | Rebuild derived datasets from source data. |
| INCREMENTAL | Process new or changed source records. |
| BACKFILL | Reprocess a defined historical date range. |

Publication date and ingestion timestamp must be treated as separate concepts.

Late-arriving articles must be supported even when their publication dates are historical.

### 8.5 DuckDB Concurrency

The initial implementation must coordinate writes to the DuckDB database.

Avoid multiple parallel Airflow tasks writing to the same DuckDB file.

Use a single coordinated writer or explicit serialization for warehouse updates.

---

## 9. OpenLineage and Marquez Requirements

OpenLineage must be integrated with Airflow through a compatible provider.

Marquez will serve as the lineage backend.

The implementation must:

- Capture DAG and task execution metadata.
- Declare logical input datasets.
- Declare logical output datasets.
- Associate datasets with processing runs.
- Record relevant execution status.

Expected lineage:

```text
tech_news.csv
      |
      v
bronze.articles
      |
      v
silver.articles
      |
      v
gold.dim_article
      |
      +----------------------+
      |                      |
      v                      v
gold.fact_arr_observation   article_embeddings
      |                      |
      v                      v
latest_arr                 top_similar_articles
      |
      v
quarterly_arr
```

Custom Python and DuckDB operations may require explicit dataset declarations, custom extractors, or manual instrumentation.

Do not assume that OpenLineage automatically discovers all Pandas transformations, DuckDB dependencies, or column-level lineage.

Provider versions must be pinned to versions compatible with the selected Airflow release.

---

## 10. Codacy and Code Quality Requirements

Codacy must be integrated into the repository.

Its responsibilities include:

- Static code analysis.
- Maintainability checks.
- Code complexity analysis.
- Security and error-prone pattern detection.
- Code duplication detection.
- Test coverage reporting.
- Pull request quality checks.

Additional tools:

| Tool | Responsibility |
|---|---|
| Ruff | Python linting and formatting |
| Pytest | Automated testing |
| Coverage.py | Test coverage measurement |
| Codacy | Centralized quality analysis |
| GitHub Actions | CI orchestration |

Suggested quality gates:

- No failing unit tests.
- No critical security findings.
- No unresolved critical code quality issues.
- Defined minimum test coverage.
- Successful Docker build.

Codacy is a development and CI/CD component, not a runtime dependency of the data pipeline.

---

## 11. Testing Requirements

### 11.1 Unit Tests

Test domain logic independently.

Required areas:

- Revenue parser.
- Currency conversion.
- Range midpoint calculations.
- Date parser.
- Category normalization.
- Company matching.
- Company age calculation.
- Company size classification.
- AI article filtering.

### 11.2 Integration Tests

Test interactions between:

- Pandas adapters and Parquet storage.
- DuckDB repositories and warehouse tables.
- Embedding generation and persistence.
- Semantic search and similarity calculations.
- Airflow tasks and application services.

### 11.3 Contract Tests

Every adapter implementation must satisfy the same relevant interface contracts.

Examples:

- Read and write behavior.
- Upsert behavior.
- Duplicate handling.
- Schema consistency.
- Type preservation.
- Transaction consistency.
- Error handling.

These tests are essential when introducing Spark or Delta Lake adapters.

### 11.4 End-to-End Tests

Execute the pipeline using the supplied source files and validate:

- Expected datasets are generated.
- Expected schemas are present.
- Business rules are respected.
- No duplicate records are created.
- Semantic search returns valid results.
- CSV exports contain the expected columns and filtering behavior.

---

## 12. Idempotency and Reliability

The implementation must support safe retries and repeated execution.

Technical requirements:

1. Generate deterministic identifiers for companies and articles.
2. Use stable keys for ARR observations.
3. Implement repository-level upsert operations.
4. Use content hashes to detect unchanged records.
5. Avoid duplicate embeddings.
6. Use transactions where supported.
7. Write CSV exports to temporary files before replacing final files.
8. Preserve the last successful output if an export fails.

Airflow retries alone do not guarantee idempotency. The application and persistence layers must enforce it.

---

## 13. Configuration Management

Business mappings and runtime configuration must be externalized.

Suggested configuration:

```text
config/
├── settings.yaml
├── category_mapping.yaml
├── currency_rates.yaml
└── company_matching.yaml
```

Configuration should include:

- Processing engine.
- Warehouse implementation.
- Storage implementation.
- Vector store.
- Lineage backend.
- Currency conversion rates.
- Category mappings.
- Company matching thresholds.
- Embedding model.
- Export filters.

Environment-specific settings and credentials must not be committed to source control.

---

## 14. CI/CD Requirements

GitHub Actions must execute automated validation on pull requests and relevant branch updates.

Suggested workflow:

```text
Git Push / Pull Request
          |
          v
Install Dependencies
          |
          v
Ruff Checks
          |
          v
Unit Tests
          |
          v
Integration Tests
          |
          v
Coverage Report
          |
          v
Codacy Analysis
          |
          v
Docker Build
          |
          v
Build Validation
```

The pipeline must fail when mandatory quality gates are not met.

Docker images should provide a reproducible runtime environment.

---

## 15. Deployment and Execution

The initial solution must be executable locally using Docker.

Docker Compose should provide the required runtime services, including:

- Airflow.
- Marquez.
- The data pipeline runtime.

DuckDB and local Parquet storage can be mounted through persistent volumes.

The execution environment must provide access to the source files and generated exports.

The README must document:

- Prerequisites.
- Environment configuration.
- Installation.
- Docker execution.
- Airflow access.
- Pipeline execution.
- Output locations.
- Test execution.
- Troubleshooting.

---

## 16. Future Migration Strategy

The architecture must support future infrastructure changes.

| Current Technology | Potential Replacement |
|---|---|
| Pandas | Apache Spark |
| DuckDB | Delta Lake |
| Local filesystem | Amazon S3 |
| DuckDB vector storage | Qdrant or another vector database |
| Local execution | Distributed execution environment |

Migration principles:

1. Keep business rules inside the domain and application layers.
2. Implement new adapters instead of rewriting use cases.
3. Preserve the existing port contracts where appropriate.
4. Validate the new adapter through contract tests.
5. Run integration and regression tests.
6. Validate schema and data compatibility.
7. Compare output correctness between implementations.

Migration is not expected to be completely transparent. SQL dialects, transaction semantics, execution models, and schema evolution differ between technologies.

The architecture should minimize the impact of those differences on business logic.

---

## 17. Technical Completion Criteria

The technical implementation will be considered complete when:

1. The project follows the defined Hexagonal Architecture boundaries.
2. Business logic is independent of Pandas and DuckDB implementations.
3. Pandas and DuckDB adapters are functional.
4. The warehouse schema is implemented.
5. The Airflow DAG successfully orchestrates the pipeline.
6. Data is persisted in Parquet and DuckDB.
7. Semantic embeddings are generated and stored.
8. Similarity search is functional.
9. OpenLineage events are delivered to Marquez.
10. Codacy and automated quality checks are integrated.
11. Unit, integration, contract, and end-to-end tests are available.
12. Pipeline execution is idempotent.
13. Docker execution is documented and reproducible.
14. All required CSV exports are generated.

---

## 18. Architectural Principles

The following principles should guide implementation decisions:

- Business logic must not depend on infrastructure.
- Airflow must orchestrate, not implement, business rules.
- Data processing and persistence must be replaceable through adapters.
- Source data must remain traceable.
- Invalid business data must not be silently converted into valid values.
- Historical observations must be preserved.
- Every transformation must be testable.
- Data quality must be measurable.
- Infrastructure changes must not require unnecessary changes to the domain layer.
- Complexity must be proportional to the dataset and expected workload.