AGENTS.md
Project Context
This repository implements the YipitData data engineering pipeline.

Before making changes, read the project requirements:
- Functional Requirements Guide — source of truth for business behavior, business rules, expected outputs, and acceptance criteria.
- Technical Requirements Guide — source of truth for architecture, technology choices, interfaces, data structures, and operational requirements.
These guides take precedence over assumptions. Do not duplicate their detailed content here. If a requirement is unclear or the guides conflict, identify the conflict and ask for clarification before changing business behavior or architecture.
Technology Baseline
Follow the Technical Requirements Guide and the versions configured in the repository.

The initial implementation uses:
- Python 3.11
- Apache Airflow 3.4.0
- Pandas for processing
- Parquet for intermediate datasets
- DuckDB for analytical storage
- Local filesystem storage
- Sentence Transformers and NumPy for semantic processing
- OpenLineage with Marquez for lineage
- Pytest, Ruff, Codacy, and GitHub Actions for quality and CI
- Docker / Docker Compose for local execution
Do not introduce Spark, Delta Lake, S3, or another replacement as part of the current implementation unless explicitly requested. Keep the architecture open to future technology substitutions through the defined interfaces.
Architecture Rules
- Keep data_platform_core aligned with Hexagonal Architecture: domain, application, ports, adapters, and infrastructure.
- Keep business rules in domain or application components, not in Airflow DAGs or infrastructure adapters.
- Make dependencies point inward. Domain and application code must not depend directly on Airflow, Pandas, DuckDB, filesystem implementations, or external services.
- Use ports, adapters, and dependency injection to isolate replaceable technologies.
- Define interfaces around application use cases; do not build generic abstractions that merely reproduce an entire framework or DataFrame API.
- Keep Airflow DAGs thin: they orchestrate application use cases and jobs.
- Avoid unnecessary layers, dependencies, and abstractions. Complexity must be proportional to the requirements and workload.
Data Engineering Rules
- Preserve raw source data and its traceability; do not mutate source files during normal processing.
- Follow the Bronze, Silver, and Gold responsibilities defined in the Technical Requirements Guide.
- Use explicit schemas for persisted datasets. Make schema changes deliberate and preserve compatibility where required.
- Keep invalid or rejected records traceable. Never silently discard invalid data or turn invalid/missing financial values into zero.
- Preserve original financial values and historical ARR observations. Do not sum ARR observations to derive historical or quarterly ARR; follow the Functional Requirements Guide for selection rules.
- Use deterministic identifiers and idempotent persistence operations. Retries or repeated runs must not create duplicate business records.
- Keep business mappings and runtime configuration externalized. Never hardcode credentials, secrets, or environment-specific settings.
Airflow and Lineage Rules
- Use Airflow for scheduling, dependencies, retries, backfills, and execution coordination—not business transformations.
- Keep XCom limited to small metadata, identifiers, parameters, and persisted-artifact references. Never pass DataFrames or large datasets through XCom.
- Make tasks deterministic and safe to retry. Coordinate writes to the shared DuckDB database; do not allow uncontrolled concurrent writers.
- Preserve OpenLineage integration with Airflow and Marquez. Declare or instrument logical input and output datasets where automatic discovery is insufficient.
- Do not replace OpenLineage with custom lineage tracking.
- Codacy is part of development and CI quality checks, not a pipeline runtime dependency.
Python and Quality Standards
- Target Python 3.11 and follow the conventions already established in the repository.
- Use type hints for public interfaces and application services; prefer explicit function signatures and focused functions.
- Use meaningful names, structured logging where practical, and meaningful exceptions. Do not suppress unexpected errors.
- Do not log credentials, tokens, or sensitive source data.
- Use Ruff and the configured Codacy checks. Do not weaken or bypass quality gates simply to make a build pass.
- Add or update Pytest coverage for behavior changes. Include unit, integration, contract, or regression tests as appropriate.
- Keep tests deterministic. Do not make tests depend on production data or uncontrolled network access.
- Adapter implementations must satisfy their relevant port contracts.
Working Process
For each task:
1. Inspect the repository structure, relevant code, configuration, documentation, and tests before editing.
2. Read the applicable sections of both requirements guides.
3. Identify the affected architectural layers and the smallest change that satisfies the request.
4. Reuse existing interfaces and components. Avoid unrelated refactoring.
5. Add or update tests and documentation when behavior, interfaces, or operational instructions change.
6. Run the relevant tests and configured quality checks using the repository's existing commands.
7. Verify that architecture boundaries, data invariants, idempotency, and lineage behavior remain intact.
Do not invent commands or claim that checks passed unless they were executed. If a check cannot be run, state that explicitly.
Completion Report
When finishing a task, summarize:
- What changed and which files were affected.
- Any relevant design decisions or assumptions.
- Tests and quality checks executed, including their results.
- Known limitations or checks that could not be performed.
Update the relevant requirements or architecture documentation when an approved decision changes. Record significant architectural decisions as ADRs when the project uses them.