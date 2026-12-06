# Development Process & Architecture Log

**Repository:** [jocosta96/analytical-data-platform](https://github.com/jocosta96/analytical-data-platform)  
**Objective:** Transform unreliable source data into trustworthy analytical datasets while preserving data lineage, handling incremental ingestion, and supporting downstream use cases (such as ARR tracking and semantic search).

---

## 1. Repository Initialization & Project Structure
Created the public GitHub repository [`analytical-data-platform`](https://github.com/jocosta96/analytical-data-platform) with a modular structure separating orchestration, core logic, configuration, and AI tooling:

```text
analytical-data-platform/
├── .codacy/             # Static analysis configuration
├── .cursor/             # AI rules, skills, and MCP integrations
├── .github/workflows/   # CI/CD automation pipelines
├── config/              # Environment and pipeline configurations
├── context/             # Reference schemas, rates, and domain context
├── dags/                # Apache Airflow DAG definitions
├── src/                 # Core Python transformation and lineage modules
├── tests/               # Pytest unit and integration test suites
├── AGENTS.md            # Universal engineering standards for AI agents
├── Dockerfile           # Multi-stage container build
├── docker-compose.yaml  # Local Airflow & Marquez (OpenLineage) stack
└── pyproject.toml       # Project metadata and uv dependency definitions
```

---

## 2. CI/CD & Developer Tooling
Established an automated quality and deployment pipeline prior to writing transformation logic:

* **Package Management (`uv`):** Adopted `uv` with `pyproject.toml` and `uv.lock` for deterministic, fast dependency resolution and virtual environment management.
* **Linting & Formatting (`Ruff`):** Enforced consistent code style and static checks on every pull request.
* **Static Analysis (`Codacy`):** Integrated Codacy to monitor code quality, security issues, and complexity metrics.
* **Testing & Coverage (`pytest`):** Configured automated unit test execution with coverage reporting to safeguard data transformations.
* **Container Registry (`Docker Hub`):** Automated multi-stage Docker image builds and pushes to Docker Hub upon merges to `main`.

---

## 3. AI-Assisted Development Workflow
Configured the repository to support structured, guardrail-driven AI pair programming:

* **Universal Context (`AGENTS.md`):** Documented core repository commands, idempotency standards, type-hint requirements, and testing rules.
* **Targeted Rules & Skills (`.cursor/`):** Scoped domain-specific coding guardrails (`.mdc` rules) and multi-step workflows (`SKILL.md` playbooks) to prevent anti-patterns in data engineering tasks.
* **Live Quality Feedback (`Codacy MCP`):** Connected Codacy via Model Context Protocol (MCP) so AI agents can inspect static analysis and security findings directly during development.

---

## 4. Raw Data Storage Design
Designed the landing zone for incoming source data to ensure traceability, replayability, and numerical accuracy:

* **Hive-Style Date Partitioning:** Structured paths as `source_system/dataset/YYYY/MM/DD` to isolate daily ingestion batches, simplify auditing, and enable clean date-range backfills.
* **Reference Data Versioning (Currency Rates):** Stored exchange rates as versioned files updated only when rate values change, avoiding redundant daily snapshots while keeping historical point-in-time lookups accurate.
* **Exact Rational Representation (`Dividend / Divisor`):** Stored currency conversion factors using separate `dividend` and `divisor` fields rather than pre-computed floats. This prevents floating-point precision loss on repeating decimals (e.g., `1 / 150` = `0.006666...`) until final calculation.

---

## 5. Bronze Layer Design
Structured the Bronze layer as an immutable, typed representation of raw inputs:

* **Partition Alignment:** Mirrored the `source_system/dataset/YYYY/MM/DD` directory layout from the raw layer for straightforward 1:1 lineage tracking and partition-level reprocessing.
* **Storage Format (`Parquet`):** Converted raw payloads into Apache Parquet to enforce column types, improve compression/read performance, and provide clean support for additive schema evolution across partitions.

---

## 6. Silver Layer & Normalization *(TBD)*
*Planned focus areas for the next phase:*

* **Data Cleansing & Parsing:** Standardize messy revenue strings, normalize timestamps/timezones in a deterministc way, and compute exact currency conversions using the raw `dividend / divisor` rates.
* **Entity Resolution:** Deduplicate records and map company aliases to canonical identifiers.
* **Data Quality & Lineage:** Enforce schema invariants before writes and emit OpenLineage metadata to Marquez across Airflow task boundaries.
