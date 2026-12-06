---
name: write-contract-tests
description: >-
  Write contract tests for a pipeline engine or job output. Use when adding an
  engine, replacing Pandas, or changing the Parquet or stats a job writes.
---

# Write contract tests

Required cases and the ban on weakening tests are in `.cursor/rules/testing.mdc` and `context/techinical_requirements.md` §11.3. Mirror `tests/contract/test_pandas_bronze.py`.

## Steps

1. Put interface checks in `tests/contract/`. Keep single-value rule tests in `tests/unit/`. Keep filesystem and DAG wiring in `tests/integration/` and `tests/unit/test_dataset_dags.py`.
2. Build the request with a fixed clock so timestamps do not drift.
3. Assert the return value is stats: counts, paths, SHA-256. Assert the stats object has no records attribute.
4. Read the Parquet with PyArrow. Check preserved source text, schema, and lineage columns (`batch_id`, `pipeline_id`, `execution_date`, `source_checksum`, `source_path`, `source_modified_at`).
5. Cover structural failure (`SourceStructureError`, no Parquet) and malformed rows (reject file written, valid rows still present, `rejects_path` is `None` when nothing was rejected).
6. A second engine must pass the same assertions and write matching Parquet. Do not edit the assertions to make an engine pass.
7. Run `uv run pytest tests/contract`.
