# Interview walkthrough

Read the sections in order. That is the order the repository was built, from `git log --reverse`. Each section is short enough to say, then show the file.

The picture of orchestration, jobs, compute, rules, and storage is [./solution-diagram.md](../context/solution-diagram.md). Debugging and where to change a rule are in [./runbook.md](./runbook.md).

Column lists, acceptance tables, and CI steps stay in the specs:

- [../context/architecture.md](../context/architecture.md) — grain, lineage, and a later batch
- [../context/functional_requirements.md](../context/functional_requirements.md) — FR-001 through FR-020
- [../context/techinical_requirements.md](../context/techinical_requirements.md) — stack, interfaces, and typed schemas (that filename spelling is the one in the repo)
- [../README.md](../README.md) — install and run
- [../src/README.md](../src/README.md) — what each job reads, writes, and returns

The assignment is messy tech news. One date of articles, company metadata, and exchange rates becomes ARR observations over time, plus semantic search, with the source article still attached.

## 1. Repo, CI, and a stack that boots

5 Dec, from the initial commit through the merge of pull request #1 (`ci-cd`).

I stood up the empty repo, GitHub Actions, Python 3.11 with uv, a Dockerfile, and Docker Compose for Airflow. The first DAG was a hello-world, so the scheduler ran before any dataset existed. The same day the functional requirements, the technical guide, and the architecture note landed under `context/`.

**Decision.** Freeze the toolchain and the written requirements before transforming a row. The tradeoff is a setup day with no analytical output, so a later change of Airflow or the package manager would have touched every job.

[../pyproject.toml](../pyproject.toml), [../.github/workflows/ci-cd.yml](../.github/workflows/ci-cd.yml), [../Dockerfile](../Dockerfile), [../docker-compose.yaml](../docker-compose.yaml), [../dags/hello_world_dag.py](../dags/hello_world_dag.py)

**If they ask:** `uv run` executes a job on the host; Compose runs Airflow and Marquez. Steps are in [../README.md](../README.md). The hello-world DAG is only the scheduler smoke test.

## 2. Pandas and DuckDB, Spark left as a later engine

5 Dec, `bb4160d` ("structured migration path"), then the functional environment in `5c11c10`.

The first architecture draft ran Spark and Delta Lake. For this batch I switched the running design to Airflow, Pandas, Parquet, and DuckDB, and kept Spark as a later implementation of the same job. A job returns paths, counts, and checksums. A DataFrame stays inside the engine. A rule on one revenue string, one date, or one company name is an ordinary function.

**Decision.** Match the local batch, about 750 articles. The tradeoff is Delta time travel and a Unity Catalog entry, which belong to a later engine. Unity Catalog catalogs Delta and Iceberg, and this warehouse is a DuckDB file.

[../context/architecture.md](../context/architecture.md), [../context/techinical_requirements.md](../context/techinical_requirements.md), [../src/analytical_data_platform/rules/](../src/analytical_data_platform/rules/)

**If they ask:** NFR-006 is the migration promise. Replacing Pandas means a new job implementation, contract tests, and a check that the written files match.

## 3. Land the files and write bronze

6 Dec, `93e011d` (bronze ingestion), then `3c6d5a4` (split the jobs), merged as pull request #2.

Sources sit under `data/00_raw/flat_files/`, dataset folder then `YYYY/MM/DD`: `tech_news.csv` and `company_metadata.json`. Bronze reads that partition, keeps values as text, and writes Parquet. The return value is `IngestStats`: paths, counts, a SHA-256 checksum, and a timestamp (FR-001). A file with the wrong shape fails the task and writes no Parquet. A malformed record goes to a reject Parquet next to the valid rows.

The first ingest wrote articles and companies in one task, under `data/10_bronze/YYYY/MM/DD/`. The next dataset commit split that into one job per dataset, and the path became `data/10_bronze/{articles,companies}/YYYY/MM/DD/`. OpenLineage asset names started in that split.

**Decision.** One dataset per job. The tradeoff is more tasks. Each dataset fails and retries on its own.

[../src/analytical_data_platform/schemas/source_files.py](../src/analytical_data_platform/schemas/source_files.py), [../src/analytical_data_platform/engines/pandas_bronze.py](../src/analytical_data_platform/engines/pandas_bronze.py), [../src/analytical_data_platform/jobs/bronze_articles.py](../src/analytical_data_platform/jobs/bronze_articles.py), [../src/analytical_data_platform/contracts/ingest.py](../src/analytical_data_platform/contracts/ingest.py), [../src/analytical_data_platform/lineage/lineage_config.py](../src/analytical_data_platform/lineage/lineage_config.py), [../tests/contract/test_pandas_bronze.py](../tests/contract/test_pandas_bronze.py), [../tests/integration/test_ingest_bronze.py](../tests/integration/test_ingest_bronze.py)

**If they ask:** `data/` is gitignored. The layout is in [../context/techinical_requirements.md](../context/techinical_requirements.md). The integration test builds the same `00_raw` tree.

## 4. Silver cleans each dataset alone

6 Dec, `da2cf37` (silver pipeline), then parameterized SQL (`c448311`) and simpler size bands (`ed3807b`), merged as pull request #3.

Silver writes `articles` and `companies` in `data/20_silver/silver.duckdb`. Each job cleans its own table. Articles parse revenue, publication date, and category, and keep the original strings and parse statuses (FR-002, FR-003, FR-004). Companies receive `company_id`, the SHA-256 of the normalized canonical name, plus aliases and a size band. The article still carries the company name from the file.

Exchange rates arrived with this step, because ARR conversion needs them. `conversion_rates.json` stores `dividend` and `divisor` (`JPY` is `1 / 150`). Bronze writes `data/10_bronze/conversion_rates/YYYY/MM/DD/`. The division happens when silver converts, so the landing file keeps the fraction exact. At this point each dataset still had its own DAG. A rerun replaces the same business key and leaves other keys in the database.

**Decision.** Company matching waits until gold. The tradeoff is that silver alone has no article-to-company link, and it can be rebuilt from bronze without a company catalog.

[../src/analytical_data_platform/jobs/silver_articles.py](../src/analytical_data_platform/jobs/silver_articles.py), [../src/analytical_data_platform/jobs/silver_companies.py](../src/analytical_data_platform/jobs/silver_companies.py), [../src/analytical_data_platform/jobs/bronze_conversion_rates.py](../src/analytical_data_platform/jobs/bronze_conversion_rates.py), [../src/analytical_data_platform/rules/revenue.py](../src/analytical_data_platform/rules/revenue.py), [../src/analytical_data_platform/rules/conversion_rates.py](../src/analytical_data_platform/rules/conversion_rates.py), [../src/analytical_data_platform/rules/dates.py](../src/analytical_data_platform/rules/dates.py), [../src/analytical_data_platform/engines/silver_schema.py](../src/analytical_data_platform/engines/silver_schema.py), [../tests/unit/test_silver_rules.py](../tests/unit/test_silver_rules.py), [../tests/contract/test_pandas_silver.py](../tests/contract/test_pandas_silver.py)

**If they ask:** slash dates are read day first, so `04/05/2024` is 4 May 2024. Calendar year, quarter, and month are a later gold dimension. Size bands are in [../src/analytical_data_platform/rules/enrichment.py](../src/analytical_data_platform/rules/enrichment.py).

## 5. Gold matches the company and stores the observation

6 Dec, `262b39d` (gold).

Gold is where the two silver tables meet. The article load resolves the company name. `dim_article` keeps `company_match_method` and `company_match_score` (FR-005, FR-006). `observation_id` is the SHA-256 of `article_id`, so one article is one observation (FR-009). A valid ARR becomes `fact_arr_observation`, with the article, the original revenue string, the currency, and the conversion rate. The article dimension still holds the row when ARR is missing or invalid.

Embeddings started here: title and summary, one `FLOAT[384]` vector per article and pinned model revision (FR-013). Each gold dataset still had its own DAG. Warehouse tables go to `data/30_gold/warehouse.duckdb`. CSV copies go to `data/30_gold/exports/`.

**Decision.** ARR is an observation attached to an article. The tradeoff is that company master data stays a dimension, and history is the fact table.

[../src/analytical_data_platform/engines/gold_schema.py](../src/analytical_data_platform/engines/gold_schema.py), [../src/analytical_data_platform/jobs/gold_articles.py](../src/analytical_data_platform/jobs/gold_articles.py), [../src/analytical_data_platform/jobs/gold_arr_observations.py](../src/analytical_data_platform/jobs/gold_arr_observations.py), [../src/analytical_data_platform/jobs/gold_embeddings.py](../src/analytical_data_platform/jobs/gold_embeddings.py), [../src/analytical_data_platform/rules/arr.py](../src/analytical_data_platform/rules/arr.py), [../src/analytical_data_platform/rules/embeddings.py](../src/analytical_data_platform/rules/embeddings.py), [../tests/contract/test_pandas_gold.py](../tests/contract/test_pandas_gold.py)

**If they ask:** an ambiguous or unmatched name stays unresolved and is reported (FR-005). The readable report file arrives with the dead-letter step below.

## 6. One DAG, writers of the same file in a line

6 Dec, `6cdaddf` (merge to a single pipeline).

The per-dataset DAGs became `yipitdata_pipeline`. Bronze tasks can run together. Silver companies finish before silver articles because both write `silver.duckdb`. Gold tasks run one after another because they share `warehouse.duckdb`. Airflow calls the jobs. Revenue parsing stays in `rules/`.

**Decision.** One pipeline DAG, with writers of one DuckDB file chained. The tradeoff is a serial gold group: the warehouse load takes the sum of those tasks, and `max_active_runs` is 1.

[../dags/yipitdata_pipeline.py](../dags/yipitdata_pipeline.py), [../tests/unit/test_dataset_dags.py](../tests/unit/test_dataset_dags.py)

**If they ask:** the `>>` lines at the bottom of the DAG are the order. Date and top-similar were inserted by the next two commits. The chain you open today is company, date, article, ARR, embeddings, top-similar, then the AI export.

## 7. Year, quarter, and month live on dim_date

6 Dec, `86a3b00` (dim_date).

`dim_date` holds `year`, `quarter`, and `month`. `latest_company_arr` keeps the latest `observation_date` per company, then the greatest `article_id` as the tie-break. `quarterly_company_arr` joins `observation_date` to `dim_date.date_day` and keeps the latest observation inside each company, year, and quarter (FR-010, FR-011). The reported `arr_usd` stays the amount on that observation. The view text is `LATEST_ARR_VIEW_DDL` and `QUARTERLY_ARR_VIEW_DDL`.

**Decision.** One calendar dimension. The tradeoff is that every quarterly question joins `dim_date`, and the article and fact grains stay on a date.

[../src/analytical_data_platform/jobs/gold_dates.py](../src/analytical_data_platform/jobs/gold_dates.py), [../src/analytical_data_platform/engines/pandas_gold_dates.py](../src/analytical_data_platform/engines/pandas_gold_dates.py), [../src/analytical_data_platform/engines/gold_schema.py](../src/analytical_data_platform/engines/gold_schema.py)

**If they ask:** the view names in `warehouse.duckdb` are `latest_company_arr` and `quarterly_company_arr`. The CSV exports are `latest_arr.csv` and `quarterly_arr.csv`.

## 8. Similar articles, dead letters, and the fact merge

7 Dec, `de4fede` (similarity, dead letters).

`top_similar_articles` is its own table: source article, rank, recommended article, cosine score. The source article is excluded. The top three are rows, so a recommendation stays queryable (FR-015). `ai_articles_enriched.csv` is a separate export for category or industry `AI_ML`, publication in 2022–2024, and valid ARR above 50 million USD (FR-012). Rows outside that cutoff remain in the warehouse. `find_similar_articles` is a read: embed the query, apply structured filters, then rank with DuckDB `array_cosine_similarity` (FR-014, FR-016).

Dead letters are `data/dlq/dead_letters.duckdb`, table `dead_letters`, outside the medallion folders. The unresolved-name CSV is `data/dlq/exports/unresolved_company_names.csv`. The article, ARR, and embedding jobs each replace only their own phase and dataset. Bronze rejects stay under `data/10_bronze`.

This commit also set the fact load. The default merge is on `observation_id`: the same id and the same ARR fields leave `created_at`, changed measurements update in place, a new id is inserted, and an id missing from the current silver snapshot is kept. `--full-refresh` deletes the fact and inserts the current frame. `dim_company`, `dim_date`, and `dim_article` stay delete-then-insert snapshots of current silver (FR-009, FR-018).

A small OpenLineage event helper landed here, on top of the asset names declared when bronze was split (FR-020). Marquez shows the graph when Compose is running and `AIRFLOW__OPENLINEAGE__TRANSPORT` points at Marquez.

**Decision.** Recommendations and rejects are tables with a rank or a reason code, and an old observation survives a later file that omits it. The tradeoff is a second DuckDB file for dead letters, and `--full-refresh` is how you drop observations the merge would have kept.

[../src/analytical_data_platform/jobs/gold_similar_articles.py](../src/analytical_data_platform/jobs/gold_similar_articles.py), [../src/analytical_data_platform/engines/similar_articles.py](../src/analytical_data_platform/engines/similar_articles.py), [../src/analytical_data_platform/engines/duckdb_dead_letters.py](../src/analytical_data_platform/engines/duckdb_dead_letters.py), [../src/analytical_data_platform/lineage/events.py](../src/analytical_data_platform/lineage/events.py), [../tests/contract/test_similar_articles.py](../tests/contract/test_similar_articles.py), [../tests/integration/test_arr_merge.py](../tests/integration/test_arr_merge.py), [../tests/integration/test_openlineage_transport.py](../tests/integration/test_openlineage_transport.py)

**If they ask:** the model revision is the commit pinned next to `MODEL_NAME` in [../src/analytical_data_platform/rules/embeddings.py](../src/analytical_data_platform/rules/embeddings.py). A reused vector keeps its stored `generated_at`.

## 9. Sample rows and parameterized SQL

7 Dec, `d42392f` (prevent SQL injection).

The last commit added a small tech-news CSV, company metadata, and conversion rates, and a test that runs those examples through the rules. The same change passes identifiers into DuckDB as parameters in the gold and similarity writers.

**Decision.** Prove the messy cases with a fixture, and keep SQL parameters out of string concatenation. The fixture is a sample. The full column contract stays in the technical guide and `gold_schema.py`.

[../tests/acceptance/test_source_examples.py](../tests/acceptance/test_source_examples.py), [../tests/acceptance/fixtures/](../tests/acceptance/fixtures/)

**If they ask:** `uv run pytest` is in [../README.md](../README.md). Counts and lineage expectations are FR-019 and FR-020.

When they want the picture, open [./solution-diagram.md](../context/solution-diagram.md). When a run fails or they ask where a rule lives, open [./runbook.md](./runbook.md).
