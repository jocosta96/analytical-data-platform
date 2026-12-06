---
name: locate-change-layer
description: >-
  Choose the package, DAG, and test to edit before changing pipeline behavior.
  Use when adding or changing ingest, transform, warehouse, a DAG task, or a
  business rule, and before opening code for a functional requirement.
---

# Locate the change layer

Read `.cursor/rules/project-standards.mdc` and `.cursor/rules/hexagonal-architecture.mdc`. Do not copy them.

## Steps

1. Name the functional requirement (`FR-001`–`FR-020` in `context/functional_requirements.md`) before editing.
2. Place the change in the live tree:
   - `src/analytical_data_platform/contracts/` — frozen request, stats, abstract job (`BronzeIngest.ingest`)
   - `src/analytical_data_platform/engines/` — Pandas writes the files
   - `src/analytical_data_platform/jobs/` — calls the engine and returns a small dict (`bronze_ingest.py`, `ingest_sources.py`)
   - `src/analytical_data_platform/schemas/` — source structure
   - `src/analytical_data_platform/lineage/` — OpenLineage asset names
   - `dags/` — TaskFlow only (`yipitdata_bronze_articles.py`, `yipitdata_bronze_companies.py`, `bronze_common.py`). Leave `hello_world_dag.py` as the smoke DAG.
   - `tests/unit`, `tests/integration`, `tests/contract`
3. When `context/architecture.md` or `context/techinical_requirements.md` (keep that filename) disagrees with the code, follow the code for paths and the requirements for behavior. Say that the docs disagree.
4. Search for an existing job first. Bronze ingest is the only job. Later jobs are `transform(bronze_path, destination) -> stats` and `write_warehouse(path) -> stats` (`context/architecture.md` §3.3).
5. Single-value rules (revenue, dates, company matching) are ordinary functions. They are not bronze-ingest logic and not DAG code.
6. Edit only that layer. Live paths are `data/00_raw/flat_files/...` and `data/10_bronze/YYYY/MM/DD/`.
