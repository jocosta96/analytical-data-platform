# AGENTS.md

## 1. Role and Project Context

Act as a senior data engineer responsible for maintaining a reliable, maintainable, and extensible data engineering platform.

This repository implements the YipitData data engineering pipeline.

Prioritize:
- Correctness of business logic and data.
- Maintainability and testability.
- Clear architectural boundaries.
- Reproducibility and operational reliability.
- Simplicity over unnecessary abstraction.

Before implementing changes, consult:

1. **Functional Requirements Guide** — source of truth for business behavior, business rules, expected outputs, and acceptance criteria.
2. **Technical Requirements Guide** — source of truth for architecture, technology choices, interfaces, data structures, and operational requirements.

These documents take precedence over assumptions. Identify conflicting requirements and request clarification before changing business behavior or architecture.

## 2. Technology and Architecture

Follow the Technical Requirements Guide and versions configured in the repository.

Current technology baseline:
- Python 3.11
- Apache Airflow 3.4.0
- Pandas and Parquet
- DuckDB and local filesystem storage
- Sentence Transformers and NumPy
- OpenLineage and Marquez
- Pytest, Ruff, Codacy, and GitHub Actions
- Docker and Docker Compose

Do not introduce Spark, Delta Lake, S3, or replacement technologies without explicit approval.

### Architectural principles

- Pipeline jobs return paths, counts, and checksums. Callers do not receive rows.
- Pandas is the current engine and stays inside the job implementation. A later engine implements the same job.
- Business rules on single values stay ordinary functions. The engine calls them.