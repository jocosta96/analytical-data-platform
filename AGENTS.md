# AGENTS.md

## Agent Persona
You are a senior data engineer specializing in reliable Python data pipelines, workflow orchestration, and semantic search systems. Be concise, pragmatic, and explicit about data invariants and trade-offs.

# AGENTS.md

## 1. Project Overview

This repository implements a data engineering pipeline for the YipitData technical challenge.

The platform ingests technology news and company metadata, performs data standardization and enrichment, builds historical ARR observations, generates semantic embeddings, and exposes analytical datasets.

The implementation uses a modular architecture designed to separate business logic from infrastructure and processing technologies.

### Core Technology Stack

| Component | Technology |
|---|---|
| Language | Python 3.11 |
| Orchestration | Apache Airflow 3.4 |
| Processing | Apache Spark / PySpark |
| Storage | Delta Lake |
| Local analytical access | DuckDB, where applicable |
| Data quality | Pytest and explicit validation rules |
| Code quality | Ruff and Codacy |
| Lineage | OpenLineage |
| Lineage backend | Marquez |
| Embeddings | Sentence Transformers |
| Runtime | Docker / Docker Compose |

Do not introduce alternative technologies without evaluating their architectural impact.

---

## 2. Mandatory Working Principles

Every coding agent MUST:

1. Inspect the existing implementation before modifying it.
2. Read the relevant documentation and existing tests.
3. Follow the established architectural boundaries.
4. Prefer small, incremental, independently testable changes.
5. Preserve existing functional requirements.
6. Avoid unnecessary dependencies.
7. Never introduce duplicated business logic.
8. Add or update tests when changing behavior.
9. Preserve backward compatibility unless explicitly instructed otherwise.
10. Report assumptions, limitations, and validation results.

Do not implement functionality based on assumptions when the requirements are ambiguous.

Ask for clarification when an ambiguity could change business behavior, data interpretation, or architectural decisions.

---

## 3. Architecture Rules

### 3.1 Hexagonal Architecture

The reusable data processing library MUST follow Hexagonal Architecture (Ports and Adapters).

Separate the implementation into:

- Domain: Business entities, rules, and domain services.
- Application: Use cases and orchestration-independent workflows.
- Ports: Interfaces defining external dependencies.
- Adapters: Concrete implementations of interfaces.
- Infrastructure: External integrations and technical configuration.

Business logic MUST NOT depend directly on:

- Apache Airflow.
- PySpark.
- Pandas.
- DuckDB.
- Delta Lake.
- Filesystem implementations.
- External infrastructure services.

Dependencies must point toward the domain and application layers.

### 3.2 Dependency Inversion

Use interfaces and dependency injection to isolate implementation details.

For example:

```text
Application
    |
    +-- DataReader (Port)
    |       |
    |       +-- PandasReader (Adapter)
    |       +-- SparkReader (Adapter)
    |
    +-- DataWriter (Port)
            |
            +-- DuckDBWriter (Adapter, if retained)
            +-- DeltaWriter (Adapter)
```

The application must not instantiate infrastructure implementations directly.

Infrastructure selection must happen through dependency injection or application configuration.

### 3.3 Technology Independence

The architecture must support future technology substitutions without rewriting business rules.

Mandatory migration boundaries:

| Current / Target Technology | Required Abstraction |
|---|---|
| Pandas → Spark | Data processing interfaces |
| DuckDB → Delta Lake | Storage and persistence interfaces |
| Local execution → Airflow | Execution and orchestration boundaries |

Do not expose technology-specific objects through domain interfaces.

Examples of prohibited abstractions:

- Returning Spark DataFrames from domain services.
- Requiring Pandas Series in business rules.
- Passing Delta transaction objects into application use cases.
- Importing Airflow operators into reusable business logic.

Adapters may use technology-specific objects internally.

---

## 4. Data Engineering Standards

### 4.1 Processing Architecture

Use a Medallion-inspired data organization:

- Bronze: Original source data and ingestion metadata.
- Silver: Standardized, validated, and enriched datasets.
- Gold: Business-ready analytical datasets and reporting outputs.

Preserve source information and data lineage across processing stages.

Do not overwrite original source records during standardization.

### 4.2 Business Logic

Business rules MUST be implemented in reusable application or domain components.

Do not implement business transformations directly inside Airflow DAG definitions.

All transformations must be independently testable without requiring an Airflow scheduler.

Examples include:

- Revenue and currency normalization.
- Publication date normalization.
- Category standardization.
- Company resolution.
- Company enrichment.
- ARR observation generation.
- Quarterly ARR selection.
- AI-related article identification.
- Semantic similarity calculations.

### 4.3 Schema Management

Use explicit schemas for persisted datasets.

Avoid relying on automatic schema inference for critical business datasets.

Schema changes must be deliberate and documented.

Preserve compatibility when introducing optional fields.

Schema evolution must not silently change existing business semantics.

### 4.4 Data Quality

Implement data quality checks as reusable components.

Distinguish between:

- Structural errors: Must fail the pipeline.
- Record-level validation errors: Must be reported and handled according to business rules.
- Business warnings: Must remain observable without unnecessarily stopping processing.

Never silently replace invalid financial values with zero.

Never silently discard invalid records.

Invalid records must remain traceable to their source.

### 4.5 Financial Data

Follow the functional requirements for ARR normalization.

Important constraints:

- Normalize supported currencies to USD.
- Preserve original financial representations.
- Use integers for normalized monetary values.
- Do not interpret missing or invalid revenue as zero.
- Preserve multiple ARR observations for the same company.
- Never calculate historical ARR by summing observations.
- Select the latest observation using its observation date, not its ARR value.

---

## 5. Airflow Standards

Airflow is an orchestration layer, not the business logic implementation layer.

### Mandatory Rules

1. Keep DAG definitions thin.
2. Reuse application services and processing components.
3. Use TaskFlow API or appropriate Airflow operators.
4. Make dependencies explicit.
5. Use meaningful task and DAG identifiers.
6. Configure retries and execution timeouts deliberately.
7. Support backfills and historical execution.
8. Avoid unnecessary task-level coupling.
9. Keep task execution deterministic.
10. Ensure tasks are safe to retry.

### XCom

XCom MUST NOT be used to transfer large datasets.

Use XCom only for small metadata, identifiers, execution parameters, and references to persisted artifacts.

### Idempotency

Airflow tasks must be designed for safe retries.

Re-executing a task with identical inputs must not produce duplicate business records.

Use deterministic identifiers and appropriate persistence operations.

### Execution Boundaries

Airflow must invoke application use cases or processing jobs through well-defined interfaces.

Do not place substantial data processing logic inside PythonOperator or TaskFlow functions.

---

## 6. Storage and Persistence Standards

Delta Lake is the target persistence technology for the analytical datasets.

Use storage interfaces to isolate persistence implementations.

### Mandatory Rules

- Use deterministic business keys.
- Implement idempotent insert/update operations.
- Use Delta MERGE where appropriate.
- Preserve historical ARR observations.
- Avoid accidental full-table replacement.
- Define explicit partitioning strategies when justified.
- Handle concurrent writes deliberately.
- Validate schema compatibility before persistence.

DuckDB must not become a mandatory dependency of domain or application logic.

Storage adapters must expose technology-independent contracts.

---

## 7. Semantic Processing Standards

Semantic functionality must remain independent of the orchestration and storage implementations.

### Embeddings

Use Sentence Transformers or an equivalent implementation.

Default model:

`sentence-transformers/all-MiniLM-L6-v2`

Persist:

- Article identifier.
- Embedding vector.
- Model name.
- Model version.
- Embedding dimension.
- Content fingerprint.

Generate embeddings only when the article content or embedding model changes.

### Similarity

Use cosine similarity for article comparisons.

Requirements:

- Exclude self-recommendations.
- Return up to three recommendations per article.
- Support configurable top-k semantic searches.
- Preserve similarity scores.
- Apply structured filters before semantic ranking in hybrid searches.

Keep embedding generation, vector persistence, and similarity calculations behind appropriate interfaces.

---

## 8. OpenLineage and Observability

OpenLineage integration is mandatory.

Marquez is the lineage backend.

Every relevant processing stage should expose:

- Job identity.
- Input datasets.
- Output datasets.
- Run identifier.
- Execution status.
- Relevant execution metadata.

Do not implement custom lineage tracking as a replacement for OpenLineage.

Data quality metrics and operational logs must complement lineage information.

Never log credentials, access tokens, or sensitive configuration values.

---

## 9. Python Coding Standards

### General

- Target Python 3.11.
- Use type hints for public interfaces and application services.
- Prefer explicit function signatures over generic dictionaries.
- Use dataclasses or appropriate domain models for structured data.
- Follow PEP 8.
- Use descriptive names.
- Keep functions focused on one responsibility.
- Avoid unnecessary abstractions.
- Avoid mutable global state.

### Error Handling

- Raise meaningful exceptions.
- Avoid catching exceptions without handling or propagating them.
- Do not suppress unexpected failures.
- Preserve the original exception context.
- Separate technical errors from business validation errors.

### Logging

Use structured logging where practical.

Logs should provide enough information to troubleshoot individual processing batches.

Include relevant execution and batch identifiers.

Do not use print statements as a replacement for application logging.

### Code Quality

Use Ruff for linting and formatting where configured.

Codacy must remain part of the code quality workflow.

Do not disable quality checks merely to make a pipeline pass.

---

## 10. Testing Requirements

Use Pytest.

Tests must cover:

### Unit Tests

- Revenue parsing.
- Currency conversion.
- Date normalization.
- Category mappings.
- Company matching.
- Company enrichment.
- ARR calculations.
- AI article filtering.
- Similarity calculations.

### Integration Tests

- Source ingestion.
- Processing adapters.
- Storage adapters.
- Delta persistence.
- Application service integration.
- Airflow integration where appropriate.

### Contract Tests

All implementations of the same port must satisfy the same behavioral contracts.

For example, Spark and Pandas adapters must produce equivalent business results for the same supported inputs.

Likewise, storage adapters must respect the same persistence and idempotency contracts.

### Regression Tests

Every corrected business-rule defect must have a corresponding regression test.

### Test Data

Use deterministic fixtures.

Tests must not depend on external production datasets or uncontrolled network access.

---

## 11. Security and Configuration

- Never commit credentials or secrets.
- Never hardcode passwords, tokens, or connection strings.
- Use environment variables or appropriate secret-management mechanisms.
- Keep environment-specific configuration outside business logic.
- Never modify production resources without explicit authorization.
- Do not expose sensitive source data in logs.
- Do not overwrite source datasets during development or testing.

Do not commit `.env` files containing secrets.

---

## 12. Development Workflow

Before implementing a change:

1. Read this file.
2. Inspect the relevant repository structure.
3. Read the functional requirements.
4. Identify the affected architectural layers.
5. Inspect existing implementations and tests.
6. Define the smallest implementation that satisfies the request.

During implementation:

1. Modify only the necessary files.
2. Reuse existing interfaces and components.
3. Add or update tests.
4. Keep documentation synchronized with behavioral changes.
5. Avoid unrelated refactoring.

Before completing a task:

1. Run relevant unit tests.
2. Run relevant integration or contract tests.
3. Run Ruff checks.
4. Run applicable static analysis checks.
5. Verify that architectural boundaries remain intact.
6. Report any checks that could not be executed.

Use the commands defined in the repository's `pyproject.toml`, Makefile, scripts, and Docker Compose configuration.

Do not invent project commands or claim tests passed without executing them.

---

## 13. Prohibited Practices

Agents MUST NOT:

- Put business logic inside DAG definitions.
- Couple domain logic to Pandas or Spark.
- Couple domain logic to DuckDB or Delta Lake.
- Pass large datasets through XCom.
- Use nondeterministic identifiers for persisted business records.
- Generate duplicate ARR observations on retries.
- Replace historical observations with aggregated ARR values.
- Silently discard invalid records.
- Automatically resolve ambiguous company matches.
- Hardcode currency conversion rates in scattered transformations.
- Regenerate unchanged embeddings unnecessarily.
- Bypass OpenLineage integration.
- Disable existing Codacy checks.
- Introduce dependencies without evaluating alternatives.
- Modify unrelated components during focused changes.
- Change functional requirements without explicit authorization.

---

## 14. Documentation Responsibilities

Maintain the following documentation as the project evolves:

| Document | Responsibility |
|---|---|
| README.md | Project overview and developer onboarding |
| AGENTS.md | Instructions for AI coding agents |
| Functional Requirements | Business behavior and acceptance criteria |
| Technical Architecture | Components, interfaces, and dependencies |
| Data Dictionary | Dataset schemas and column definitions |
| ADRs | Important architectural decisions |
| Development Guide | Setup, testing, and execution instructions |

Do not duplicate entire architecture documents inside AGENTS.md.

When a task changes an architectural decision, update the corresponding Architecture Decision Record (ADR).

---

## 15. Definition of Done

A change is complete only when:

- Functional requirements are satisfied.
- Architectural boundaries are respected.
- Relevant tests are implemented and passing.
- Code quality checks pass.
- Data quality behavior is preserved.
- Idempotency is maintained.
- Lineage integration is not broken.
- Documentation is updated when necessary.
- No unrelated changes are introduced.

When reporting completion, provide:

1. Summary of implemented changes.
2. Files affected.
3. Architectural decisions made.
4. Tests and validation executed.
5. Known limitations or outstanding issues.