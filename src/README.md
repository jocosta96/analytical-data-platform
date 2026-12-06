# analytical-data-platform

Internal library for the analytical platform.

## Bronze ingest

`PandasBronzeIngest` implements the `BronzeIngest` job. It reads a source file, writes bronze Parquet, and returns `IngestStats`. The stats contain paths, counts, a SHA-256 checksum, and a timestamp. They do not contain rows.

`IngestSources` runs that job for `tech_news.csv` and `company_metadata.json` under one batch id.

- CSV values stay text, including empty revenue fields.
- JSON company objects are flattened in the engine. The object key becomes `company_name`, and nested JSON types are preserved.
- Every bronze row adds `source_file`, `source_path`, `source_checksum`, `source_modified_at`, `ingested_at`, `execution_date`, `pipeline_id`, and `batch_id`.
- `pipeline_id` is the Airflow DAG run id. `execution_date` is the Airflow logical date that selects the source partition.
- A file with the wrong structure raises `SourceStructureError` and writes no Parquet for that file.
- A malformed record is written to a reject Parquet. Valid rows are still written to bronze. When nothing is rejected, no reject file is written.

Output files for one execution date, under `data/10_bronze/YYYY/MM/DD/`:

- `articles.parquet`
- `companies.parquet`
- `articles_rejects.parquet` and `companies_rejects.parquet` when that source has rejected rows

Airflow DAGs `yipitdata_bronze_articles` and `yipitdata_bronze_companies` run once per day. Each TaskFlow task receives `ds` and `run_id`, declares OpenLineage input and output `Asset`s on the task, and returns paths and counts. Logical dataset names live in `analytical_data_platform.lineage.lineage_config`. The container reads files from `/opt/airflow/data` (`DATA_ROOT`).
