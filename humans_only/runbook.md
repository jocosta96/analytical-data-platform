# Interview runbook

Jump here when someone asks you to debug, explain, or add a behavior. Walkthrough order is in [presentation.md](./presentation.md). The medallion picture is in [solution-diagram.md](../context/solution-diagram.md). Install, the full command list, and example queries stay in [README.md](../README.md).

`yipitdata_pipeline` is the only pipeline DAG. Each task calls one dataset job. A job returns paths, counts, and checksums. Pandas stays inside `engines/`. The DAG does not contain business rules.

## 1. Where to start

| You need | Open |
|---|---|
| How to run it | [README.md](../README.md) |
| Grain, lineage, reliability | [context/architecture.md](../context/architecture.md) |
| Business rules FR-001–FR-020 | [context/functional_requirements.md](../context/functional_requirements.md) |
| Technology, interfaces, typed schemas | [context/techinical_requirements.md](../context/techinical_requirements.md) |
| What each job reads, writes, and returns | [src/README.md](../src/README.md) |
| Task order | [dags/yipitdata_pipeline.py](../dags/yipitdata_pipeline.py), function `yipitdata_pipeline` |
| One dataset per job | [src/analytical_data_platform/jobs/](../src/analytical_data_platform/jobs/) |
| Pandas that writes files | [src/analytical_data_platform/engines/](../src/analytical_data_platform/engines/) |
| Single-value rules | [src/analytical_data_platform/rules/](../src/analytical_data_platform/rules/) |
| Request and stats types | [src/analytical_data_platform/contracts/](../src/analytical_data_platform/contracts/) |
| Source file shape | [src/analytical_data_platform/schemas/](../src/analytical_data_platform/schemas/) |
| OpenLineage asset names | [src/analytical_data_platform/lineage/](../src/analytical_data_platform/lineage/) |
| Rule tests | [tests/unit/](../tests/unit/) |
| File and DuckDB behavior | [tests/integration/](../tests/integration/) |
| Engine output contract | [tests/contract/](../tests/contract/) |
| Hand-checked source examples | [tests/acceptance/](../tests/acceptance/) |

Paths for one logical date live in [jobs/partitions.py](../src/analytical_data_platform/jobs/partitions.py), function `bronze_run_paths`. Partitions are `dataset/YYYY/MM/DD`.

- Raw: `data/00_raw/flat_files/{tech_news,company_metadata,currency_conversion_dates}/YYYY/MM/DD/`
- Bronze: `data/10_bronze/{articles,companies,conversion_rates}/YYYY/MM/DD/`
- Silver: `data/20_silver/silver.duckdb`
- Gold: `data/30_gold/warehouse.duckdb` and `data/30_gold/exports/`
- Dead letters: `data/dlq/dead_letters.duckdb`

Task groups in `yipitdata_pipeline`: `bronze` (rates, articles, and companies can run together), `silver` (`transform_companies` then `transform_articles`), `gold` (`load_dim_company` → `load_dim_date` → `load_dim_article` → `load_arr_observations` → `generate_article_embeddings` → `load_top_similar_articles` → `export_ai_articles`). Silver companies finish before silver articles because both write `silver.duckdb`. Gold tasks that write `warehouse.duckdb` or `dead_letters.duckdb` stay on that chain.

## 2. Debugging by symptom

### Source file rejected / `SourceStructureError`

A structural failure means the file itself does not match the contract in [schemas/source_files.py](../src/analytical_data_platform/schemas/source_files.py) (`ARTICLES`, `COMPANIES`, `CONVERSION_RATES`). The bronze job writes no Parquet for that file.

Start at [engines/pandas_bronze.py](../src/analytical_data_platform/engines/pandas_bronze.py), class `PandasBronzeIngest`, method `ingest`. The exception type is `SourceStructureError` in [errors.py](../src/analytical_data_platform/errors.py). Jobs: `run_bronze_articles_ingest`, `run_bronze_companies_ingest`, `run_bronze_conversion_rates_ingest`.

How it shows up: the bronze task fails and the log contains `source_path: message` (missing file, empty file, wrong columns, duplicate CSV header, bad JSON shape). There is no new `articles.parquet`, `companies.parquet`, or `conversion_rates.parquet` for that date.

A bad record is a separate path. Valid rows still land in bronze Parquet. Rejected rows go to `articles_rejects.parquet`, `companies_rejects.parquet`, or `conversion_rates_rejects.parquet` in that dataset’s date folder under `data/10_bronze`. When nothing is rejected, no reject file is written. Bronze rejects stay under `data/10_bronze`. They stay out of `data/dlq/`.

A new structural check goes in `schemas/source_files.py` and `PandasBronzeIngest`. A new row-level reject stays in the bronze engine. Tests: [tests/unit/test_bronze_ingest.py](../tests/unit/test_bronze_ingest.py) and [tests/integration/test_ingest_bronze.py](../tests/integration/test_ingest_bronze.py).

### Revenue parsed wrong, null ARR, missing fact row

`parse_revenue` in [rules/revenue.py](../src/analytical_data_platform/rules/revenue.py) turns one source string into a `RevenueParse` (`VALID`, `MISSING`, `UNDISCLOSED`, `INVALID_FORMAT`, `UNSUPPORTED_CURRENCY`). Silver calls it from [engines/silver_blocks.py](../src/analytical_data_platform/engines/silver_blocks.py). Rates come from bronze conversion rows through `currency_rates_from_rows` in [rules/conversion_rates.py](../src/analytical_data_platform/rules/conversion_rates.py). Supported codes are USD, EUR, GBP, and JPY.

The fact row is decided later. [rules/arr.py](../src/analytical_data_platform/rules/arr.py): `is_valid_arr` requires status `VALID` and a whole-number `arr_usd`. `arr_rejection_reason` returns `MISSING_ARR` when the status is `MISSING`, and `INVALID_ARR` for every other non-valid status. [engines/pandas_gold_arr.py](../src/analytical_data_platform/engines/pandas_gold_arr.py), class `PandasArrGold`, writes those letters and only valid rows into `fact_arr_observation`. The article still stays on `dim_article`.

How it shows up: `revenue_parse_status` on silver `articles` and gold `dim_article` is anything other than `VALID`, `arr_usd` is null, and `fact_arr_observation` has no row for that `article_id`. `data/dlq/dead_letters.duckdb` has `phase = 'gold'`, `dataset = 'fact_arr_observation'`, and `reason_code` `MISSING_ARR` or `INVALID_ARR`. The ARR job payload includes `observation_count` and `dead_letter_count`. `dim_article` stats include `invalid_or_missing_arr_count`.

A new revenue rule goes in `rules/revenue.py`. The silver engine keeps calling `parse_revenue`. A new fact-inclusion rule goes in `rules/arr.py` and `PandasArrGold`. Tests: [tests/unit/test_silver_rules.py](../tests/unit/test_silver_rules.py), [tests/unit/test_embedding_identity.py](../tests/unit/test_embedding_identity.py) (`test_arr_rejection_reason_splits_missing_from_invalid`), [tests/integration/test_arr_merge.py](../tests/integration/test_arr_merge.py).

### Date wrong or ambiguous

FR-003 in [context/functional_requirements.md](../context/functional_requirements.md): ISO `YYYY-MM-DD` first, then day-first mixed parsing, so `04/05/2024` is 4 May 2024. The parse is in [engines/silver_blocks.py](../src/analytical_data_platform/engines/silver_blocks.py), `_parse_dates` (`dayfirst=True`). Status is `publication_date_status` in [rules/dates.py](../src/analytical_data_platform/rules/dates.py). Silver stores `published_date`, `original_published_date`, and `date_parse_status`. Year, quarter, and month are absent from the silver article table.

Year, quarter, and month live on `dim_date` only. [engines/pandas_gold_dates.py](../src/analytical_data_platform/engines/pandas_gold_dates.py), class `PandasDateGold`, calls `publication_parts` and `replace_table` on `dim_date`. `quarterly_company_arr` joins `fact_arr_observation.observation_date` to `dim_date.date_day`. Company age uses the publication year from `publication_parts` inside [engines/pandas_gold_articles.py](../src/analytical_data_platform/engines/pandas_gold_articles.py) `_dimension`, then `company_age` in [rules/enrichment.py](../src/analytical_data_platform/rules/enrichment.py).

How it shows up: `date_parse_status` is `INVALID` or `MISSING`, `published_date` is null, `dim_date` has no `date_day` for that source value, and quarterly ARR omits the observation. A slash date that looks like a US month-first date is the usual surprise.

A new date rule goes in `rules/dates.py`. The day-first parse stays in `_parse_dates`. A new calendar column goes on `DIM_DATE_FIELDS` in [engines/gold_schema.py](../src/analytical_data_platform/engines/gold_schema.py) and in `PandasDateGold._dimension`. Test: [tests/unit/test_date_parse.py](../tests/unit/test_date_parse.py).

### Category or AI filter wrong

Article category is `normalize_category` in [rules/categories.py](../src/analytical_data_platform/rules/categories.py), using `DEFAULT_CATEGORY_MAPPING` and `category_key`. Silver applies it in `silver_blocks._with_categories`. Silver `is_ai_related` follows the article category only: `_with_ai` calls `is_ai_related(category, None)` from [rules/enrichment.py](../src/analytical_data_platform/rules/enrichment.py).

Company industry is mapped with the same function on the company silver job. Gold `dim_article` keeps the article `category`. It has no `is_ai_related` column. The AI CSV uses both sides: [rules/ai_articles.py](../src/analytical_data_platform/rules/ai_articles.py) `ai_article_eligible` calls `is_ai_related(category, industry)`, requires a publication date in 2022–2024 (`PUBLISHED_FROM` inclusive, `PUBLISHED_BEFORE` exclusive), and requires a valid ARR strictly greater than `ARR_MINIMUM_EXCLUSIVE` (`50_000_000`). [engines/pandas_gold_ai_export.py](../src/analytical_data_platform/engines/pandas_gold_ai_export.py), class `PandasAiArticleExport`, writes `ai_articles_enriched.csv`. Those filters are export rules. They do not write dead letters.

How it shows up: silver `category_status` is `UNMAPPED` or `MISSING` and `category` is null. An article is missing from the AI CSV because the category and the matched industry are both outside `AI_ML`, the date is outside 2022–2024, or ARR is missing, invalid, or at most 50 million. `ai_article_excluded_for_arr` counts the in-window AI rows whose valid ARR is too small. The export payload includes `row_count` and `excluded_by_arr_count`.

A new label goes in `DEFAULT_CATEGORY_MAPPING`. A new AI-export predicate goes in `rules/ai_articles.py` and is called from `PandasAiArticleExport`. Tests: [tests/unit/test_silver_rules.py](../tests/unit/test_silver_rules.py), [tests/unit/test_ai_articles.py](../tests/unit/test_ai_articles.py).

### Company unmatched or ambiguous

Silver stores the article’s original `company_name`. Company matching runs in the gold article load. `write_articles` in [engines/duckdb_silver.py](../src/analytical_data_platform/engines/duckdb_silver.py) drops leftover `unmatched_companies` and `ambiguous_company_matches` tables when they exist.

Start at [rules/companies.py](../src/analytical_data_platform/rules/companies.py): `normalize_company_name`, `company_id_for`, `CompanyIndex.match`, and `match_company`. Order is exact canonical name, explicit alias, then RapidFuzz. A score at or above the accept threshold (default 95) matches only when no second candidate also reaches that threshold. Scores in the review band (default 85) stay `AMBIGUOUS` and receive no `company_id`. `company_id` is SHA-256 of the normalized canonical name.

The engine is [engines/pandas_gold_articles.py](../src/analytical_data_platform/engines/pandas_gold_articles.py), class `PandasArticleGold`, functions `_catalog` and `_dimension`. The job is `run_gold_articles` in [jobs/gold_articles.py](../src/analytical_data_platform/jobs/gold_articles.py). Unresolved rows become dead letters with `reason_code` `AMBIGUOUS` or `UNMATCHED` (`_unresolved_letters`) and a CSV at `data/dlq/exports/unresolved_company_names.csv`.

How it shows up: `dim_article.company_match_status` is `UNMATCHED` or `AMBIGUOUS`, `company_id` is null, age and size are null, and the fact row has no company. Query `dead_letters` for `dataset = 'dim_article'`. The article gold payload includes `ambiguous_count` and `unmatched_count`.

A new match rule goes in `rules/companies.py`. Threshold defaults live on `ArticleGoldRequest` in [contracts/gold.py](../src/analytical_data_platform/contracts/gold.py). Tests: [tests/unit/test_silver_rules.py](../tests/unit/test_silver_rules.py) and [tests/acceptance/test_source_examples.py](../tests/acceptance/test_source_examples.py) (`test_gold_article_match_age_and_size`).

### Duplicate or missing ARR history

`observation_id` is SHA-256 of `article_id` (`observation_id_for` in [rules/arr.py](../src/analytical_data_platform/rules/arr.py)). One article is one observation. Dimensions (`dim_company`, `dim_date`, `dim_article`) are replaced from the current silver snapshot: `replace_table` deletes the table contents and inserts the frame. `fact_arr_observation` merges. [engines/duckdb_gold.py](../src/analytical_data_platform/engines/duckdb_gold.py) `merge_fact_arr` updates changed measurement fields, inserts a new `observation_id`, and leaves an id that is absent from this snapshot in the table. `created_at` stays when the matched fields are unchanged. `--full-refresh` on the ARR job deletes the fact table and inserts the current frame (`PandasArrGold` calls `replace_table` when `full_refresh` is true).

Silver history uses a different key. `write_articles` and `write_companies` delete rows for this `execution_date` or for an incoming `article_id` / `company_id`, then insert. A rerun of the same day replaces those keys. A later day adds new keys and updates keys that appear again. A missing business key raises `SilverInputError`.

How it shows up: an article removed from silver is still in `fact_arr_observation` after a merge, and it is gone after `--full-refresh`. Two fact rows for one story means two different `article_id` values, because the observation id is a hash of that key. A duplicate silver row for the same day means the upsert did not run, or two processes wrote `silver.duckdb`. A schema column-list mismatch drops and recreates that table (`_ensure_table` in `duckdb_silver.py` and `duckdb_gold.py` compares `information_schema` names to the field list and runs `DROP TABLE` before `CREATE TABLE IF NOT EXISTS`). That wipe applies to the table being written.

A change to identity goes in `observation_id_for`. A change to merge versus replace goes in `merge_fact_arr` and `PandasArrGold`. Test: [tests/integration/test_arr_merge.py](../tests/integration/test_arr_merge.py).

### Embedding not reused or invalid

The pinned model is `MODEL_NAME` and `MODEL_REVISION` in [rules/embeddings.py](../src/analytical_data_platform/rules/embeddings.py) (`sentence-transformers/all-MiniLM-L6-v2`, revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`). `embedding_text` is `"{title}. {summary}"`. `embedding_content_hash` is SHA-256 of that text. `is_valid_embedding` requires 384 finite numbers.

Reuse is in [engines/pandas_gold_embeddings.py](../src/analytical_data_platform/engines/pandas_gold_embeddings.py), `_embed`. The cache key is `(article_id, model_version)`. A stored row is reused when `content_hash` matches. The reused row keeps its stored `generated_at`. `ArticleEmbedder.embed` loads `SentenceTransformer(model_name, revision=model_version)`. `replace_embeddings` still rewrites the `article_embeddings` table and the CSV. An invalid vector is omitted and written as `INVALID_EMBEDDING` through `_invalid_letters` and `replace_dead_letter_slice`.

How it shows up: `generated_at` changed even though title and summary did not, which means the hash or `model_version` changed. A new revision invalidates every cache key. The article is missing from `article_embeddings` and `dead_letters` has `dataset = 'article_embeddings'` and `reason_code = 'INVALID_EMBEDDING'`. The embedding payload includes `generated_count`, `reused_count`, and `invalid_count`.

A new model pin goes in `rules/embeddings.py`. Reuse policy stays in `_embed`. Tests: [tests/unit/test_embedding_identity.py](../tests/unit/test_embedding_identity.py) and [tests/contract/test_pandas_gold.py](../tests/contract/test_pandas_gold.py) (`test_invalid_embeddings_are_counted_and_omitted`).

### Similarity results look wrong

Two reads exist.

The batch table is the job `run_gold_similar_articles` in [jobs/gold_similar_articles.py](../src/analytical_data_platform/jobs/gold_similar_articles.py). [engines/pandas_gold_similar.py](../src/analytical_data_platform/engines/pandas_gold_similar.py), class `PandasSimilarGold`, calls `rank_top_similar` in [engines/duckdb_gold.py](../src/analytical_data_platform/engines/duckdb_gold.py). That SQL uses `array_cosine_similarity` on `article_embeddings`, requires the same `model_version`, excludes the source article, and keeps rank `<= top_k` (default 3 on `SimilarGoldRequest`). Ties break on `recommended_article_id`.

The ad hoc read is `find_similar_articles` in [engines/similar_articles.py](../src/analytical_data_platform/engines/similar_articles.py). It embeds `query_text` with `ArticleEmbedder`, applies `SimilarityFilters` in SQL (dates, category, industry, company name, minimum ARR, strict ARR, company size, and `ai_related` for category or industry `AI_ML`), then ranks. `find_similar_to_article` uses the stored embedding for one article and excludes that article. Default `top_k` is 5. It opens the warehouse read-only. It is not a DAG task.

How it shows up: neighbors change after embeddings are regenerated, a filter drops the candidate before ranking, or the query model revision does not match `article_embeddings.model_version`. The source article is excluded from its own list. An empty `article_embeddings` table raises `GoldInputError` from `rank_top_similar`. A missing warehouse file raises `GoldInputError` from `find_similar_articles`.

A new batch ranking rule goes in the SQL inside `duckdb_gold.py` and the job request’s `top_k`. A new query filter goes on `SimilarityFilters` and `_QUERY`. Test: [tests/contract/test_similar_articles.py](../tests/contract/test_similar_articles.py).

### DuckDB lock / two writers

`silver.duckdb` has two writers: `run_silver_companies` then `run_silver_articles`. `warehouse.duckdb` is written by every gold job from companies through top-similar. `dead_letters.duckdb` is written by the article, ARR, and embedding gold jobs (`replace_dead_letter_slice` deletes and inserts only that job’s `phase` and `dataset`). The DAG chains those tasks. `max_active_runs` is 1. Local commands must be run one writer at a time. The order is in [README.md](../README.md).

How it shows up: DuckDB raises a lock error or reports that the file is already open, or a task fails immediately after another task that uses the same file. Airflow task ids are the function names inside each `TaskGroup` (`ingest_*`, `transform_*`, `load_*`, `generate_article_embeddings`, `export_ai_articles`).

A new writer of `silver.duckdb` is chained after `transform_articles` or inserted in that silver chain. A new writer of `warehouse.duckdb` or `dead_letters.duckdb` is one new task on the gold chain. Leave `yipitdata_pipeline` as the only pipeline DAG. Test: [tests/unit/test_dataset_dags.py](../tests/unit/test_dataset_dags.py).

### CSV export stale or partial

Every gold CSV goes through `write_csv` in [engines/duckdb_gold.py](../src/analytical_data_platform/engines/duckdb_gold.py). It writes `{name}.tmp` in the same folder and then replaces the destination. A killed job leaves the previous CSV in place and may leave a `.tmp` file. The published file is the last successful replace.

Exports under `data/30_gold/exports/`: `dim_company.csv`, `dim_date.csv`, `dim_article.csv`, `fact_arr_observation.csv`, `latest_arr.csv`, `quarterly_arr.csv`, `article_embeddings.csv`, `top_similar_articles.csv`, `ai_articles_enriched.csv`. Views `latest_company_arr` and `quarterly_company_arr` are rebuilt in the ARR job (`replace_arr_views`) before those two CSVs. The AI export reads `dim_article`, `dim_company`, and `article_embeddings`, so it runs after embeddings.

How it shows up: a CSV timestamp is older than the warehouse table, a `.tmp` file is sitting beside it, or `ai_articles_enriched.csv` lacks columns that exist only after embeddings. Regenerate by rerunning the gold commands in the README order. Silver must already exist for that data root.

A new CSV is one job that calls `write_csv` for its own file, plus one DAG task after the tables it reads. Test the job’s contract under [tests/contract/](../tests/contract/).

### Lineage missing in Marquez

Asset names are the `Asset` objects in [lineage/lineage_config.py](../src/analytical_data_platform/lineage/lineage_config.py). Each task in [dags/yipitdata_pipeline.py](../dags/yipitdata_pipeline.py) declares `inlets` and `outlets` from that module. Airflow emits OpenLineage when the Compose stack sets `AIRFLOW__OPENLINEAGE__TRANSPORT` (see `docker-compose.yaml`, URL `http://marquez:5000`). Marquez is `http://localhost:3000` unless `MARQUEZ_WEB_PORT` changes. A local `uv run pytest` or a local job CLI does not send events to Marquez.

[lineage/events.py](../src/analytical_data_platform/lineage/events.py) `emit_task_lineage` builds one COMPLETE event from those assets. The integration test passes a local transport. The Compose transport is what reaches Marquez.

How it shows up: the DAG succeeded in the UI and Marquez has no run. Check that Compose is up and `AIRFLOW__OPENLINEAGE__TRANSPORT` is set. A task with no inlet or outlet will omit that dataset.

A new dataset name goes in `lineage_config.py` and on that task’s `inlets` or `outlets`. Test: [tests/integration/test_openlineage_transport.py](../tests/integration/test_openlineage_transport.py).

### Airflow task failed

Open the failed task inside group `bronze`, `silver`, or `gold`. The task return value is the job payload (paths, counts, checksums, and failure counts such as `invalid_count`). Airflow logs show the exception and the structured `logger.info` line from the job. Shared retries are in [dags/bronze_common.py](../dags/bronze_common.py): 1 retry, 2 minutes apart, 30 minute timeout. `DATA_ROOT` inside the container is `/opt/airflow/data`. The logical date `ds` selects the partition. DAG param `show_frames` defaults to false and is passed only into the two silver tasks.

How it shows up:

- `SourceStructureError`, `SilverInputError`, or `GoldInputError`: the message is `path: reason`.
- Import error or missing source file: the date folder under `data/00_raw/flat_files/` does not match `ds`.
- Lock: another writer still holds the DuckDB file. Follow the chain above.
- Embedding task: the first run downloads the sentence-transformers model. Later failures show up in the embedding counts and in `INVALID_EMBEDDING` letters.

Business logic stays in the job the task calls. Fix the job, then rerun that task after its upstream writers have succeeded.

## 3. Adding something new

One dataset per job. A job that writes every dataset does not belong here. `yipitdata_pipeline` stays the only pipeline DAG.

### A business rule on one value

Put the function in [src/analytical_data_platform/rules/](../src/analytical_data_platform/rules/). It takes ordinary values and returns a status, id, or parsed result. The engine calls it. The DAG stays free of that rule.

Examples already in that shape: `parse_revenue`, `publication_date_status`, `normalize_category`, `match_company`, `is_ai_related`, `observation_id_for`, `embedding_content_hash`.

Test: a new test in [tests/unit/](../tests/unit/) that calls the function with values, with no DataFrame and no DuckDB file.

### A new source column through bronze, silver, and `dim_article`

1. Add the field on `ARTICLES` or `COMPANIES` in [schemas/source_files.py](../src/analytical_data_platform/schemas/source_files.py) so bronze keeps the source text.
2. Add the column to `ARTICLE_FIELDS` or `COMPANY_FIELDS` in [engines/silver_schema.py](../src/analytical_data_platform/engines/silver_schema.py) and map it in [engines/silver_blocks.py](../src/analytical_data_platform/engines/silver_blocks.py). A column-list change drops and recreates that silver table on the next write.
3. Add the column to `DIM_ARTICLE_FIELDS` (and `SILVER_ARTICLE_COLUMNS` if the gold load reads it) in [engines/gold_schema.py](../src/analytical_data_platform/engines/gold_schema.py). Copy it in `PandasArticleGold._dimension`. The same column-list check drops and recreates `dim_article`.
4. Company matching stays in the gold article load.

Tests: extend [tests/unit/test_bronze_ingest.py](../tests/unit/test_bronze_ingest.py), [tests/contract/test_pandas_silver.py](../tests/contract/test_pandas_silver.py), and [tests/contract/test_pandas_gold.py](../tests/contract/test_pandas_gold.py).

### A new gold table or CSV export

Add one module under [jobs/](../src/analytical_data_platform/jobs/), one engine class under [engines/](../src/analytical_data_platform/engines/), and request/stats types in [contracts/gold.py](../src/analytical_data_platform/contracts/gold.py). The job returns a payload of paths, counts, and checksums.

Register column names in `gold_schema.py`. Write the table with `replace_table` or a dedicated writer in `duckdb_gold.py`, and the CSV with `write_csv`.

Add one `@task` in the `gold` group of [dags/yipitdata_pipeline.py](../dags/yipitdata_pipeline.py), with inlets and outlets from `lineage_config.py`. Chain it after the tasks that write the same DuckDB file. `export_ai_articles` is the pattern for a CSV that reads tables another task just wrote.

Test: a contract test that the job writes the file and returns stats, plus `test_pipeline_dag_groups_tasks_and_serializes_duckdb_writers` in [tests/unit/test_dataset_dags.py](../tests/unit/test_dataset_dags.py).

### A new category or currency

Category: add the source label and taxonomy code to `DEFAULT_CATEGORY_MAPPING` in [rules/categories.py](../src/analytical_data_platform/rules/categories.py). `category_key` already folds case and punctuation. Industry uses the same mapping on the company silver path. `AI_ML` is the code `is_ai_related` and `ai_article_eligible` compare.

Currency: `parse_revenue` accepts symbols and codes for USD, EUR, GBP, and JPY. Other codes become `UNSUPPORTED_CURRENCY`. A new code needs a rate pair in the conversion-rate source (`{CODE}_USD`), an entry in `_SUPPORTED` in [rules/conversion_rates.py](../src/analytical_data_platform/rules/conversion_rates.py), and a branch in `parse_revenue`. Missing supported rates raise `ValueError` from `currency_rates_from_rows`.

Tests: [tests/unit/test_silver_rules.py](../tests/unit/test_silver_rules.py) and [tests/unit/test_conversion_rates.py](../tests/unit/test_conversion_rates.py).

### A new dead-letter reason

Define the code next to the rule that decides it (`MISSING_ARR`, `INVALID_ARR`, `INVALID_EMBEDDING`, `AMBIGUOUS`, `UNMATCHED`). Build a `DeadLetter` in the gold engine that owns that dataset and call `replace_dead_letter_slice` in [engines/duckdb_dead_letters.py](../src/analytical_data_platform/engines/duckdb_dead_letters.py) with `PHASE_GOLD` and that dataset name. The writer deletes and inserts only that phase and dataset. Columns are `phase`, `dataset`, `reason_code`, `entity_id`, `batch_id`, `pipeline_id`, `execution_date`, `recorded_at`, and `payload`.

The article still lands in `dim_article` when the reason is an ARR or match failure. An invalid embedding is omitted from `article_embeddings`. A kept historical ARR observation is not a dead letter. Silver does not write dead letters. AI export filters are not dead letters.

If the new writer also touches `dead_letters.duckdb`, chain that DAG task with the other DLQ writers. Test the reason with a unit test on the rule and an integration or contract test that the slice contains the code.

## 4. Commands to reproduce locally

Full command list, Docker, ports, and example queries: [README.md](../README.md). From the repository root, after `uv sync --locked`:

```bash
uv run ruff check .
uv run pytest
```

Run one logical date in the order in the README. Flags that exist on the job CLIs are defined in [jobs/local_run.py](../src/analytical_data_platform/jobs/local_run.py):

- `--date YYYY-MM-DD` selects the partition. Omit it to use today UTC.
- `--data-root` defaults to `data`.
- `--pipeline-id` defaults to `local`.
- `--show-frames` exists on `silver_articles` and `silver_companies` only. It logs that dataset’s frames. Leave it off for a regular load.
- `--full-refresh` exists on `gold_arr_observations` only. It deletes `fact_arr_observation` and inserts the current frame. Omit it to merge on `observation_id`.

```bash
uv run python -m analytical_data_platform.jobs.bronze_conversion_rates --date 2026-12-05
uv run python -m analytical_data_platform.jobs.bronze_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.bronze_companies --date 2026-12-05
uv run python -m analytical_data_platform.jobs.silver_companies --date 2026-12-05
uv run python -m analytical_data_platform.jobs.silver_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_companies --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_dates --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_arr_observations --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_embeddings --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_similar_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_ai_articles --date 2026-12-05
```

Each command prints JSON stats through `print_payload`. The payload has paths and counts.

Open the warehouse read-only after a gold load (the full snippet is in the README):

```bash
uv run python - <<'PY'
import duckdb
con = duckdb.connect("data/30_gold/warehouse.duckdb", read_only=True)
print(con.execute("SELECT * FROM latest_company_arr LIMIT 5").fetchdf())
PY
```

Close that connection before a gold job writes the same file. Year and quarter in analytical queries come from `dim_date`, joined on `fact.observation_date = dim_date.date_day`.

Airflow: `docker compose up --build`, unpause `yipitdata_pipeline`, and trigger it with the logical date of the source partition. The UI is on port 8080. Marquez is on port 3000 when the Compose transport is set.

## 5. Sibling interview files

- [presentation.md](./presentation.md) — walkthrough in development order.
- [solution-diagram.md](../context/solution-diagram.md) — medallion diagram.
