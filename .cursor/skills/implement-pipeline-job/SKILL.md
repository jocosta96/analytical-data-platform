---
name: implement-pipeline-job
description: >-
  Implement a pipeline job that reads inputs, writes files, and returns stats.
  Use when adding or changing bronze ingest, a transform job, or a warehouse
  write, including request types, engines, and reject handling.
---

# Implement a pipeline job

Follow `.cursor/rules/hexagonal-architecture.mdc`. Details live in `context/architecture.md` §3, `context/techinical_requirements.md` §3, and `src/README.md`.

Use the bronze code as the pattern: `contracts/ingest.py`, `engines/pandas_bronze.py`, `jobs/bronze_articles.py`. One job writes one dataset and lives in its own module. `run_bronze_articles_ingest` does not write companies.

## Steps

1. Add a frozen request and a frozen stats type in `contracts/`. Stats hold paths, counts, checksums, and failure counts. No row list and no DataFrame field. Bronze uses `IngestRequest` and `IngestStats`.
2. Put the abstract job beside those types, as `BronzeIngest.ingest` does.
3. Implement the engine under `engines/`. Pandas objects stay inside that module.
4. A `jobs/` function calls the engine for one dataset and returns a small dict, as `run_bronze_articles_ingest` and `run_silver_articles` do. Put that function in its own module. Do not add a function that writes every dataset or a command flag that selects the dataset.
5. Call single-value business rules as ordinary functions from the engine.
6. A structural mismatch raises `SourceStructureError` (`errors.py`) and writes no Parquet for that file. A bad record goes to reject Parquet; valid rows are still written. No rejects means `rejects_path` is `None`.
7. Preserve source text and the lineage columns already written in bronze: `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, `batch_id`.
