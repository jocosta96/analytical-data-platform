# Decision log

This file records choices that shaped the repository. It is not the data model and it is not the runbook.

Current behavior lives in:

- [`context/architecture.md`](context/architecture.md) — model grain, lineage, and reliability past one local batch
- [`context/functional_requirements.md`](context/functional_requirements.md) — business rules
- [`context/techinical_requirements.md`](context/techinical_requirements.md) — technology, interfaces, and typed schemas
- [`README.md`](README.md) — how to run the pipeline

## Choices

**One dataset per job.** Bronze, silver, and gold are task groups inside `yipitdata_pipeline`. A task reads its inputs and writes one dataset.

**Date partitions on the files, business keys in the databases.** Raw and bronze files use `dataset/YYYY/MM/DD`. Silver upserts `article_id` and `company_id` in one DuckDB file. Gold dimensions are rebuilt from the full silver snapshot.

**Rates as dividend and divisor.** `conversion_rates.json` stores `dividend` and `divisor` so a factor such as JPY (`1 / 150`) stays exact until the conversion.

**Company matching in gold.** Silver cleans articles and companies separately. The article dimension is where a company name becomes a `company_id`, with the match method and score kept on the row.

**ARR is an observation, with a source article.** `fact_arr_observation` stores one valid article ARR. Latest and quarterly views pick the latest observation date. They do not sum ARR and they do not treat the value as company master data.

**Embeddings stay in the warehouse.** Vectors are DuckDB `FLOAT[384]` arrays. Similar articles are a separate table of rank and score, so each recommendation stays queryable.

**Spark, Delta Lake, and Unity Catalog stay deferred.** Pandas and DuckDB fit the local batch. A later engine implements the same jobs.
