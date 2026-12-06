---
name: implement-pipeline-job
description: >-
  Implement a pipeline job that reads inputs, writes files, and returns stats.
  Use when adding or changing bronze ingest, a transform job, or a warehouse
  write, including request types, engines, and reject handling.
---

# Implement a pipeline job

Follow `.cursor/rules/hexagonal-architecture.mdc`. Details live in `context/architecture.md` §3, `context/techinical_requirements.md` §3, and `src/README.md`.

Use the bronze code as the pattern: `contracts/ingest.py`, `engines/pandas_bronze.py`, `jobs/ingest_sources.py`, `jobs/bronze_ingest.py`.

## Steps

1. Add a frozen request and a frozen stats type in `contracts/`. Stats hold paths, counts, checksums, and failure counts. No row list and no DataFrame field. Bronze uses `IngestRequest` and `IngestStats`.
2. Put the abstract job beside those types, as `BronzeIngest.ingest` does.
3. Implement the engine under `engines/`. Pandas objects stay inside that module.
4. A `jobs/` function calls the engine and returns a small dict, as `run_bronze_articles_ingest`, `run_bronze_companies_ingest`, and `_stats_payload` do. `IngestSources` is the job that talks to the engine.
5. Call single-value business rules as ordinary functions from the engine.
6. A structural mismatch raises `SourceStructureError` (`errors.py`) and writes no Parquet for that file. A bad record goes to reject Parquet; valid rows are still written. No rejects means `rejects_path` is `None`.
7. Preserve source text and the lineage columns already written in bronze: `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, `batch_id`.
