# analytical-data-platform

What each job reads, writes, and returns. Install, run, and example queries are in the repository [`README.md`](../README.md). Business rules are in [`context/functional_requirements.md`](../context/functional_requirements.md). Column types are in [`context/techinical_requirements.md`](../context/techinical_requirements.md). The warehouse narrative is in [`context/architecture.md`](../context/architecture.md).

## Bronze ingest

`PandasBronzeIngest` implements the `BronzeIngest` job. It reads a source file, writes bronze Parquet, and returns `IngestStats`. The stats contain paths, counts, a SHA-256 checksum, and a timestamp. They do not contain rows.

`run_bronze_articles_ingest` writes the article file. `run_bronze_companies_ingest` writes the company file. Neither call writes the other dataset.

- CSV values stay text, including empty revenue fields.
- JSON company objects are flattened in the engine. The object key becomes `company_name`, and nested JSON types are preserved.
- Every bronze row adds `source_file`, `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, and `batch_id`.
- `pipeline_id` is the Airflow DAG run id. `execution_date` is the Airflow logical date that selects the source partition.
- A file with the wrong structure raises `SourceStructureError` and writes no Parquet for that file.
- A malformed record is written to a reject Parquet. Valid rows are still written to bronze. When nothing is rejected, no reject file is written.

Output files for one execution date. The dataset comes before the date:

- `data/10_bronze/articles/YYYY/MM/DD/articles.parquet`
- `data/10_bronze/companies/YYYY/MM/DD/companies.parquet`
- `articles_rejects.parquet` and `companies_rejects.parquet` in that dataset's date folder when that source has rejected rows

Airflow DAG `yipitdata_pipeline` runs every dataset. Task groups are `bronze`, `silver`, and `gold`. Each task calls one dataset job, receives `ds` and `run_id`, declares OpenLineage input and output `Asset`s, and returns paths and counts. Logical dataset names live in `analytical_data_platform.lineage.lineage_config`. The container reads files from `/opt/airflow/data` (`DATA_ROOT`).

Bronze Parquet is written with an explicit Arrow schema and no Pandas schema metadata.

Run one dataset locally from the repository root:

```bash
uv run python -m analytical_data_platform.jobs.bronze_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.bronze_companies --date 2026-12-05
```

`--data-root` defaults to `data`. `--pipeline-id` defaults to `local`. Omit `--date` to use today UTC.

## Silver transform

`PandasArticleSilver` upserts the `articles` table in `data/20_silver/silver.duckdb`. It reads bronze articles only and keeps the original company name. `PandasCompanySilver` upserts `companies` in that same database. It reads `data/reference/company_aliases.csv` and stores each company's alias list. Gold later matches those two silver tables. Each job writes only its own table. Each returns stats with the database path, a content checksum, counts, and data-quality counts. The stats do not contain rows.

The business key is `article_id` for articles and `company_id` for companies. Running the same day again replaces those keys. A later day adds new keys and updates keys that appear again. `SELECT * FROM articles` returns every stored day.

`show_frames` defaults to false. When true, that dataset's engine logs the full DataFrame after each of its blocks. Regular loads leave the flag false. The pipeline DAG exposes the same flag and defaults it to false.

Run one dataset locally from the repository root:

```bash
uv run python -m analytical_data_platform.jobs.bronze_conversion_rates --date 2026-12-05
uv run python -m analytical_data_platform.jobs.bronze_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.silver_articles --date 2026-12-05 --show-frames
uv run python -m analytical_data_platform.jobs.silver_companies --date 2026-12-05
```

Article silver reads bronze conversion rates for the same date. Raw rates live at `data/00_raw/flat_files/currency_conversion_dates/YYYY/MM/DD/conversion_rates.json`.

Leave off `--show-frames` for a regular load. The command prints paths and counts. The frames go to the log.

Blocks call ordinary functions for revenue, publication dates, categories, company matching, company age, and company size. Pandas stays inside the engine.

Slash dates are read day first, so `04/05/2024` is 4 May 2024. Silver articles do not store year, quarter, or month. Missing, undisclosed, and invalid revenue stay null. `is_ai_related` on a silver article follows the article category. Gold applies the matched company industry when it builds `dim_article`.

## Gold warehouse

Each gold job writes one dataset into `data/30_gold/warehouse.duckdb` and a CSV under `data/30_gold/exports/`. Callers receive paths, counts, and checksums. Column lists are in the technical guide.

`dim_company` is one row per silver company. `dim_article` is one row per silver article, including invalid ARR, with the company match, age, and size. `fact_arr_observation` keeps one row per valid ARR. The default load merges on `observation_id`: unchanged ARR fields leave `created_at`, changed fields update the measurements, a new id is inserted, and an id missing from the current snapshot is kept. `--full-refresh` on the ARR command deletes the fact table and inserts the current frame. Dimensions stay delete-then-insert. `latest_company_arr` and `quarterly_company_arr` pick the latest observation date, not the maximum or the sum. `article_embeddings` stores one `FLOAT[384]` vector per article and model revision. The revision is `MODEL_REVISION` next to `MODEL_NAME` in `rules/embeddings.py` (`1110a243fdf4706b3f48f1d95db1a4f5529b4d41` for `sentence-transformers/all-MiniLM-L6-v2`), not the sentence-transformers package version. A reused row keeps its stored `generated_at`. `top_similar_articles` stores the top three other articles for each source article, with rank and cosine score. `find_similar_articles` is a read: it embeds a query, applies structured filters, then ranks with DuckDB `array_cosine_similarity`. `find_similar_to_article` ranks from a stored embedding and leaves that article out. `ai_related` keeps category or industry `AI_ML`. `arr_greater_than` keeps ARR strictly above the cutoff. `ai_articles_enriched.csv` is a separate export: category or industry is `AI_ML`, the publication date is in 2022–2024, and ARR is valid and greater than 50 million USD. Those export filters are not dead letters.

Dead letters live in `data/dlq/dead_letters.duckdb`, table `dead_letters`, outside the medallion numbers. Columns are `phase`, `dataset`, `reason_code`, `entity_id`, `batch_id`, `pipeline_id`, `execution_date`, `recorded_at`, and `payload` (JSON string). Each job deletes and inserts only its own phase and dataset. This slice writes gold rows only: `dim_article` reasons `AMBIGUOUS` and `UNMATCHED`, `article_embeddings` reason `INVALID_EMBEDDING`, and `fact_arr_observation` reasons `MISSING_ARR` and `INVALID_ARR`. Articles still land in `dim_article`. A kept historical ARR observation is not a dead-letter row. Bronze reject Parquet stays under `data/10_bronze`. Silver does not write dead letters and still raises when a business key is missing. The unresolved-name CSV is `data/dlq/exports/unresolved_company_names.csv`. Review that report before adding a row to `data/reference/company_aliases.csv`. Add a row only when the article name is an existing catalog company under another name. Company matching compares a key that removes spacing and trailing legal forms, then tries exact name, alias, a slash-joined name whose parts are the same company, and RapidFuzz. `company_id` stays the hash of the case-folded name with collapsed whitespace.

Inside `yipitdata_pipeline`, bronze tasks can run together. Silver companies finish before silver articles, because both write `silver.duckdb`. Gold then runs in order: company dimension, date dimension, article dimension, ARR observations, embeddings, top-similar articles, and the AI export. Year, quarter, and month live on `dim_date`. The quarterly ARR view joins that dimension. Those tasks write or read `warehouse.duckdb` one at a time. The article, ARR, and embedding tasks also write `dead_letters.duckdb`, so they stay on that same chain. OpenLineage assets include `gold.top_similar_articles` and `dlq.dead_letters`. Marquez shows lineage only when the pipeline runs in Docker Compose with `AIRFLOW__OPENLINEAGE__TRANSPORT` pointed at Marquez. Delta Lake and Unity Catalog stay deferred.

```bash
uv run python -m analytical_data_platform.jobs.gold_companies --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_dates --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_arr_observations --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_embeddings --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_similar_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_ai_articles --date 2026-12-05
```

Add `--full-refresh` to the ARR command when the fact table should be deleted and loaded from the current frame. Omit it to merge.
