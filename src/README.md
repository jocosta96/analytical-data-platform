# analytical-data-platform

Internal library for the analytical platform.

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

`PandasArticleSilver` upserts the `articles` table in `data/20_silver/silver.duckdb`. It reads bronze articles only and keeps the original company name. `PandasCompanySilver` upserts `companies` in that same database. The star schema joins those bronze datasets later. Each job writes only its own table. Each returns stats with the database path, a content checksum, counts, and data-quality counts. The stats do not contain rows.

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

Slash dates are read day first, so `04/05/2024` is 4 May 2024. Silver articles do not store year, quarter, or month. Missing, undisclosed, and invalid revenue stay null. `is_ai_related` on a silver article follows the article category. The matched company industry is applied by the star schema.

## Gold warehouse

Each gold job writes one dataset into `data/30_gold/warehouse.duckdb` and a CSV under `data/30_gold/exports/`. The technical guide shows `data/gold/`; the live tree uses numbered folders, so gold continues `10_bronze` and `20_silver`. Callers receive paths, counts, and checksums.

`dim_company` is one row per silver company. `dim_article` is one row per silver article, including invalid ARR, with the company match, age, and size. `fact_arr_observation` keeps one row per valid ARR. `latest_company_arr` and `quarterly_company_arr` pick the latest observation date, not the maximum or the sum. `article_embeddings` stores one `FLOAT[384]` vector per article and model version and skips regeneration when the title, summary, and model version are unchanged. `ai_articles_enriched.csv` is a separate export: category or industry is `AI_ML`, the publication date is in 2022–2024, and ARR is valid and greater than 50 million USD.

Inside `yipitdata_pipeline`, bronze tasks can run together. Silver companies finish before silver articles, because both write `silver.duckdb`. Gold then runs in order: company dimension, date dimension, article dimension, ARR observations, embeddings, and the AI export. Year, quarter, and month live on `dim_date`. The quarterly ARR view joins that dimension. Those tasks write or read `warehouse.duckdb` one at a time.

```bash
uv run python -m analytical_data_platform.jobs.gold_companies --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_dates --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_articles --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_arr_observations --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_embeddings --date 2026-12-05
uv run python -m analytical_data_platform.jobs.gold_ai_articles --date 2026-12-05
```
