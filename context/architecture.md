# YipitData — Data Architecture

**Version:** 3.0  
**Status:** Current  
**Role:** Data architecture document for the pipeline.

This document explains the model, how an analytical row traces back to a source article, and how a later batch stays consistent with batches already loaded. The decoupling diagram, the medallion write order, and the warehouse ER diagram are in `context/solution-diagram.md`. Business rules and acceptance criteria are in `context/functional_requirements.md`. Typed columns are in `context/techinical_requirements.md`. How to run the pipeline is in `README.md`.

---

## 1. What the pipeline produces

The pipeline turns one partition of technology-news articles and company metadata into two analytical products:

1. Company ARR observations over time, with the source article still attached.
2. A vector index over article title and summary, with a stored top-three similarity list.

A valid revenue value on an article is a reported ARR observation for that article's company as of `published_date`. The source column remains `revenue`. Cleaned outputs use `arr_usd`. An observation is not company master data: the fact row keeps `article_id`, the original revenue string, the currency, and the conversion rate.

Required files after a gold load, under `data/30_gold/exports/`:

| File | Grain |
|---|---|
| `dim_company.csv` | One canonical company |
| `dim_date.csv` | One calendar date |
| `dim_article.csv` | One source article, including articles with no usable ARR |
| `fact_arr_observation.csv` | One valid ARR observation |
| `latest_arr.csv` | Latest observation date per company |
| `quarterly_arr.csv` | Latest observation in each company and calendar quarter |
| `article_embeddings.csv` | One vector per article and model revision |
| `top_similar_articles.csv` | One recommendation: source article, rank 1–3, recommended article, score |
| `ai_articles_enriched.csv` | Downstream AI extract. It does not replace the table files |

The warehouse views are `latest_company_arr` and `quarterly_company_arr` in `data/30_gold/warehouse.duckdb`. The CSV names above are the exports of those views.

Unresolved company names are a quality report, `data/dlq/exports/unresolved_company_names.csv`, not a warehouse dimension.

---

## 2. Layers

```text
data/00_raw/flat_files/{dataset}/YYYY/MM/DD/     immutable landing files
        |
        v
data/10_bronze/{dataset}/YYYY/MM/DD/*.parquet   typed copy, original text kept
        |
        v
data/20_silver/silver.duckdb                    articles and companies, cleaned apart
        |
        v
data/30_gold/warehouse.duckdb                   dimensions, ARR facts, embeddings
data/30_gold/exports/*.csv
data/dlq/dead_letters.duckdb                    row-level rejects with a reason
```

Each Airflow task writes one dataset. Bronze tasks can run together. Silver companies finish before silver articles because both write `silver.duckdb`. Gold then runs one warehouse writer at a time: company, date, article, ARR observations, embeddings, top-similar articles, AI export.

### Bronze

Bronze reads one source file and writes Parquet for that dataset and logical date. Values stay text, including empty revenue. A file with the wrong structure fails the task and writes no Parquet. A malformed record goes to a reject Parquet beside the valid rows. Every row carries `source_file`, `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, and `batch_id`.

Landing files:

- `tech_news/YYYY/MM/DD/tech_news.csv`
- `company_metadata/YYYY/MM/DD/company_metadata.json`
- `currency_conversion_dates/YYYY/MM/DD/conversion_rates.json`

Rates are stored as `dividend` and `divisor` (`EUR_USD` is `1.10 / 1.00`, `JPY_USD` is `1.00 / 150.00`). The division happens when silver converts ARR, so a repeating factor is not rounded in the landing file.

### Silver

Silver standardizes each dataset on its own. It does not match articles to companies.

`articles` parses revenue, publication date, and category, and keeps the original strings and parse statuses. `is_ai_related` follows the article category only. Year, quarter, and month are not stored here.

`companies` assigns `company_id`, standardizes industry, attaches aliases from `data/reference/company_aliases.csv`, and sets `company_size_category` from `employee_count`.

Both tables live in `data/20_silver/silver.duckdb`. A rerun for a logical date deletes rows for that `execution_date` and rows whose business key appears in the incoming batch, then inserts the incoming rows. `SELECT * FROM articles` is every stored day, one row per `article_id`.

### Gold

Gold is where the two silver datasets meet.

The article load reads all silver articles and all silver companies. It resolves the article company name, copies company attributes onto the article, and calculates `company_age` and `company_size_category`. Articles with a missing or invalid ARR stay on `dim_article`. Only a valid ARR becomes a fact row.

---

## 3. Warehouse model

The warehouse is a small star schema. `dim_date` holds the calendar attributes so article and fact rows store a date and join for year and quarter.

| Table | Grain | Key | Role |
|---|---|---|---|
| `dim_company` | Canonical company | `company_id` | Company attributes from silver companies |
| `dim_date` | Calendar date | `date_day` | `year`, `quarter`, `month` |
| `dim_article` | Source article | `article_id` | Cleaned article, match result, ARR parse, lineage |
| `fact_arr_observation` | Valid ARR observation | `observation_id` | Reported ARR as of the publication date |
| `article_embeddings` | Article and model revision | `article_id`, `model_version` | `FLOAT[384]` vector |
| `top_similar_articles` | One recommendation | `source_article_id`, `rank` | Top three other articles and the cosine score |

`company_id` is the SHA-256 of the case-folded canonical name with internal whitespace collapsed. `observation_id` is the SHA-256 of `article_id`, so one article has one observation. A later correction of the amount or the matched company updates that same observation. `article_id` is the source article identifier.

### How to read ARR over time

`fact_arr_observation` is the history. Filter or join it to `dim_company` and `dim_article`.

`latest_company_arr` keeps one row per `company_id`: the greatest `observation_date`, then the greatest `article_id` as a tie-break. Rows with a null company or a null observation date are excluded. The view does not use the maximum `arr_usd`.

`quarterly_company_arr` joins `observation_date` to `dim_date.date_day` and keeps the latest observation inside each company, year, and quarter, with the same tie-break. It does not sum observations. The view DDL is `LATEST_ARR_VIEW_DDL` and `QUARTERLY_ARR_VIEW_DDL` in `src/analytical_data_platform/engines/gold_schema.py`.

### Lineage back to the article

An ARR row points at `article_id` and `company_id`. `dim_article` keeps `original_revenue`, `original_company_name`, `revenue_parse_status`, `company_match_status`, `company_match_method`, `company_match_score`, `source_file`, `source_checksum`, `pipeline_id`, and `batch_id`. The fact keeps `original_revenue`, `original_currency`, `conversion_rate`, and `batch_id`. Bronze still has the untouched source text and the source checksum.

### Invalid and missing values

| Situation | Article dimension | ARR fact | Dead letter |
|---|---|---|---|
| Revenue missing or undisclosed | Row kept, `arr_usd` null, status `MISSING` or `UNDISCLOSED` | Omitted | `MISSING_ARR` |
| Revenue unparseable or unsupported | Row kept, `arr_usd` null | Omitted | `INVALID_ARR` |
| Company ambiguous or unmatched | Row kept, `company_id` null | A valid ARR is still inserted, with a null `company_id`. `latest_company_arr` keeps only rows that have a company | `AMBIGUOUS` or `UNMATCHED` |
| Invalid embedding | Article row kept | Unchanged | `INVALID_EMBEDDING` |

Dead letters live in `data/dlq/dead_letters.duckdb`, outside the medallion folders. A job replaces only its own phase and dataset. A historical fact that the merge keeps is not a dead letter. Bronze rejects stay in `data/10_bronze/.../*_rejects.parquet`. Silver raises when `article_id` or `company_id` is missing; it does not write dead letters.

The AI extract is a consumer filter, not a reject: category or company industry is `AI_ML`, publication date is in 2022–2024, and ARR is valid and greater than 50 million USD. An article that fails the filter stays in the warehouse.

### Similar articles

`find_similar_articles` is a read. It embeds the query, joins embeddings to `dim_article` and `dim_company`, applies structured filters, then ranks with DuckDB `array_cosine_similarity`. `find_similar_to_article` uses one stored embedding as the query vector and excludes that article. `ai_related` is category or industry `AI_ML`. `arr_greater_than` is a strict ARR cutoff.

`top_similar_articles` is the persisted form of that search for the corpus: for each article, the three other articles with the highest cosine similarity. The source article is excluded. Rank and score are columns, so the relationship is queryable without a packed list on `ai_articles_enriched.csv`. The AI extract carries the article's own `embedding`.

---

## 4. A later batch

The dataset is small enough to run locally. The same jobs accept another logical date without a second code path.

**Landing and bronze are partitioned.** A new day writes `dataset/YYYY/MM/DD` and leaves earlier partitions in place. Reprocessing one date rewrites that partition.

**Silver accumulates by business key.** The incoming batch replaces its own execution date and any key it contains. A new article id is inserted. The same article id from a later file replaces the stored row. Days that are not in the batch remain.

**Gold dimensions are a snapshot of current silver.** `dim_company`, `dim_date`, and `dim_article` are deleted and inserted from the full silver tables. An article or company that is no longer in silver disappears from the dimension on the next gold load.

**The ARR fact merges.** The default load matches on `observation_id`. Equal ARR fields leave the row, including `created_at`. Changed measurements update in place and leave `created_at`. A new id is inserted. An id that is absent from the current article snapshot stays in the fact, so an observation is not dropped only because today's article file omitted it. `--full-refresh` deletes the fact and inserts the current frame. Dimensions stay delete-and-insert either way.

**Publication date and batch date are different.** `observation_date` is the article's publication date. `execution_date` and `pipeline_id` identify the batch that landed the file. An article published in 2023 can arrive in a later partition and still take its place in the history by `observation_date`.

**Backfill is an explicit logical date.** The DAG schedule does not catch up missed days. Trigger `yipitdata_pipeline` for the partition date, or run the job modules for that `--date`. Because gold reads all of silver, load every silver day that should be visible before rebuilding gold.

**Schema changes rebuild the table.** When the declared column list no longer matches the stored table, silver and gold drop that table and create it again. The next successful load fills it from the frame that job writes. After a silver column change, rerun the logical dates that should remain, then rerun gold. A dropped fact table no longer contains observations that the merge had been retaining; the following load inserts the current valid observations, and `--full-refresh` is the explicit way to accept that smaller set.

**One writer per DuckDB file.** Silver companies then silver articles. Gold tasks are chained. Airflow `max_active_runs` is 1. Retries are safe because the keys are deterministic and the writes replace or merge those keys. CSV exports are written to a temporary file and then replace the previous file.

OpenLineage asset names are declared in `src/analytical_data_platform/lineage/lineage_config.py` (`bronze.articles` through `gold.ai_articles_enriched`, plus `dlq.dead_letters`). Marquez shows the graph when the Compose stack is running and `AIRFLOW__OPENLINEAGE__TRANSPORT` points at Marquez. A local pytest run does not send events unless the test supplies a transport.

---

## 5. Decisions

| Choice | Why |
|---|---|
| Pandas now, same job contract later | Callers receive paths, counts, and checksums. A later engine implements the job. Single-value rules stay ordinary functions in `rules/`. |
| Parquet bronze, DuckDB silver and gold | Bronze stays a typed file per day. Silver and gold need upserts, joins, and `FLOAT[384]` in one process. |
| Match companies in gold | Silver can be rebuilt from bronze without a company catalog. The match method and score are visible on `dim_article`. Ambiguous names stay unresolved. |
| `dim_date` for year, quarter, and month | Article and fact grains stay on the date. Quarterly ARR cannot drift from a second copy of the calendar. |
| Merge the fact, replace the dimensions | Dimensions describe the current cleaned snapshot. Observations are history and survive a file that no longer contains an old article. |
| DuckDB cosine similarity | The corpus is the local article set. An approximate index can wait until latency requires it. |
| Dead letters beside the medallion | Rejects have a reason code and a payload. They are not mixed into the fact and they are not silent zeros. |
| GitHub Actions for CI/CD | `.github/workflows/ci-cd.yml` runs Ruff, Pytest, and Codacy on pull requests and on `main`, then builds the image. Docker Hub receives the image only from `main`. CI does not write the warehouse. |

Spark, Delta Lake, Unity Catalog, object storage, and a separate vector database are deferred. Unity Catalog does not catalog this DuckDB file. Replacing the engine means a new implementation of the existing jobs, contract tests, and a check that the written data matches.
