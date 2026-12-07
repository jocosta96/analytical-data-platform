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
   - `src/analytical_data_platform/jobs/` — one module per dataset job, including the bronze, silver, and gold modules (`gold_companies.py`, `gold_dates.py`, `gold_articles.py`, `gold_arr_observations.py`, `gold_embeddings.py`, `gold_similar_articles.py`, `gold_ai_articles.py`)
   - `src/analytical_data_platform/schemas/` — source structure
   - `src/analytical_data_platform/lineage/` — OpenLineage asset names
   - `dags/yipitdata_pipeline.py` — one DAG. Task groups are bronze, silver, and gold. Shared settings are in `bronze_common.py`. Leave `hello_world_dag.py` as the smoke DAG.
   - `tests/unit`, `tests/integration`, `tests/contract`
3. When `context/architecture.md` or `context/techinical_requirements.md` (keep that filename) disagrees with the code, follow the code for paths and schemas and `context/functional_requirements.md` for business behavior. Say that the docs disagree.
4. Search for an existing job first. Each job writes one dataset. Gold jobs already load `data/30_gold/warehouse.duckdb`. Company matching runs in the gold article load, which reads the silver article and company tables.
5. Single-value rules (revenue, dates, company matching) are ordinary functions. They are not bronze-ingest logic and not DAG code.
6. Edit only that layer. A partition is `dataset/YYYY/MM/DD`, never `YYYY/MM/DD/dataset`. Live paths are `data/00_raw/flat_files/{tech_news,company_metadata,currency_conversion_dates}/YYYY/MM/DD/`, `data/10_bronze/{articles,companies,conversion_rates}/YYYY/MM/DD/`, and `data/20_silver/silver.duckdb`.
