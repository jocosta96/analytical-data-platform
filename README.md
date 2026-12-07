# analytical-data-platform

Transform unreliable source data into trustworthy analytical datasets while preserving lineage, handling incremental ingestion, and supporting future use cases.

The pipeline reads one date partition of source files, writes bronze Parquet and a silver DuckDB database, then loads the gold warehouse and the CSV exports. Each job returns paths, counts, and checksums.

| Document | What it answers |
|---|---|
| This file | Install, run, regenerate the CSVs, example queries |
| [`context/architecture.md`](context/architecture.md) | Data model, lineage, and reliability past one local batch |
| [`context/solution-diagram.md`](context/solution-diagram.md) | Decoupling, medallion, and warehouse ER diagrams |
| [`context/functional_requirements.md`](context/functional_requirements.md) | Business rules and acceptance criteria |
| [`context/techinical_requirements.md`](context/techinical_requirements.md) | Technology, interfaces, and typed schemas |
| [`src/README.md`](src/README.md) | What each job reads, writes, and returns |

## System requirements
*Airflow and Marquez are optional steps, the pipeline is able to run with pyton

- Python 3.11
- [uv](https://docs.astral.sh/uv/) for the local Python run
- Docker Engine and Docker Compose v2 for Airflow and Marquez
- Free disk for the Airflow images and the sentence-transformers model used by the embedding job
- Ports `8080` (Airflow) and `3000` (Marquez), unless `.env` changes `AIRFLOW_WEB_PORT` or `MARQUEZ_WEB_PORT`

Source files for a logical date `YYYY-MM-DD` live under `data/00_raw/flat_files/`:

- `tech_news/YYYY/MM/DD/tech_news.csv`
- `company_metadata/YYYY/MM/DD/company_metadata.json`
- `currency_conversion_dates/YYYY/MM/DD/conversion_rates.json`

Company aliases are separate from the vendor metadata. `data/reference/company_aliases.csv` has columns `company_name` and `alias`. After a run, open `data/dlq/exports/unresolved_company_names.csv`. Add an alias row only when that article name is the same catalog company under another name, such as an acronym or a rebrand. Leave the row unresolved when the company is not in the metadata, or when one string names two companies. Rerun silver companies and gold articles. A resolved name leaves the report.

## Installation

From the repository root:

```bash
uv sync --locked
```

That installs the project and the development tools into `.venv`. Check the install with:

```bash
uv run ruff check .
uv run pytest
```

Copy the sample environment and replace the placeholder secrets before starting Docker:

```bash
cp .env.sample .env
```

`.env.sample` sets Postgres, the Airflow admin user, OpenLineage, host ports, and `AIRFLOW_UID`. Set `AIRFLOW_UID` to your user id (`id -u`) so the bind-mounted files stay writable. Generate a Fernet key and use it for `AIRFLOW_FERNET_KEY` and `AIRFLOW_API_SECRET_KEY`:

```bash
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Also replace `AIRFLOW_JWT_SECRET` and `AIRFLOW_ADMIN_PASSWORD`. Do not commit `.env`.

Start the stack:

```bash
docker compose up --build
```

Rebuild the image after `pyproject.toml` or `uv.lock` changes. `dags/` and `src/` are bind-mounted, so later Python and DAG edits apply on the next task run.

- Airflow: `http://localhost:8080` (or `AIRFLOW_WEB_PORT`). Sign in with `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from `.env`.
- Marquez: `http://localhost:3000` (or `MARQUEZ_WEB_PORT`)

New DAGs are paused. Unpause `yipitdata_pipeline` in the Airflow UI before it will run. Inside the containers, `DATA_ROOT` is `/opt/airflow/data`, which is the repository `data/` directory.

## Run the pipeline with Python

Run the jobs in this order for one logical date. `--data-root` defaults to `data`. `--pipeline-id` defaults to `local`. Omit `--date` to use today UTC. Article silver reads the conversion-rate bronze file for the same date, so ingest rates first.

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

Each command prints paths and counts. Add `--show-frames` on a silver command only when you want that dataset's frames in the log.

Silver companies and silver articles both write `data/20_silver/silver.duckdb`. The gold jobs write `data/30_gold/warehouse.duckdb`. Run those writers one at a time.

## Run the pipeline with Airflow

`yipitdata_pipeline` is the pipeline DAG. Task groups are `bronze`, `silver`, and `gold`. Open the Airflow UI, unpause the DAG, and trigger it with the logical date of the source partition. That date selects the `dataset/YYYY/MM/DD` files.

Bronze tasks can run together. Silver companies finish before silver articles. Gold then runs company dimension, date dimension, article dimension, ARR observations, embeddings, top-similar articles, and the AI export, one task at a time.

Marquez shows lineage only when this Compose stack is running and `AIRFLOW__OPENLINEAGE__TRANSPORT` points at Marquez. A local pytest run does not send events to Marquez.

## Regenerate the CSV outputs

The required files are written under `data/30_gold/exports/`:

- `dim_company.csv`
- `dim_date.csv`
- `dim_article.csv`
- `fact_arr_observation.csv`
- `latest_arr.csv`
- `quarterly_arr.csv`
- `article_embeddings.csv`
- `top_similar_articles.csv`
- `ai_articles_enriched.csv`

`ai_articles_enriched.csv` is the downstream AI extract. It includes an article when the category or the company industry is `AI_ML`, the publication date is in 2022–2024, and ARR is valid and greater than 50 million USD. It does not replace the table CSVs.

With Python, regenerate them by rerunning the gold commands in the same order as above. Silver must already exist for that data root. The embedding job reuses a stored vector when the title, summary, and pinned model revision are unchanged, and it keeps that row's `generated_at`. It still rewrites `article_embeddings.csv`. The ARR command merges `fact_arr_observation` on `observation_id`. Add `--full-refresh` to delete that table and insert the current frame.

With Airflow, trigger `yipitdata_pipeline` again from the UI for the same logical date. That reruns every stage and replaces those CSVs. The DAG writes each CSV through a temporary file, then replaces the previous file.

## Example queries

Open the warehouse after a gold load:

```bash
uv run python - <<'PY'
import duckdb

con = duckdb.connect("data/30_gold/warehouse.duckdb", read_only=True)
print(con.execute("SELECT * FROM latest_company_arr LIMIT 5").fetchdf())
print(con.execute("SELECT * FROM quarterly_company_arr LIMIT 5").fetchdf())
print(
    con.execute(
        """
        SELECT year, quarter, count(*) AS observations
        FROM fact_arr_observation AS fact
        JOIN dim_date ON fact.observation_date = dim_date.date_day
        GROUP BY year, quarter
        ORDER BY year, quarter
        """
    ).fetchdf()
)
PY
```

`latest_company_arr` is the newest observation date per company. `quarterly_company_arr` is the newest observation in each company and calendar quarter. Year and quarter come from `dim_date`. Articles with a missing or invalid ARR stay on `dim_article` and are absent from `fact_arr_observation`.

Read the AI extract without loading the warehouse:

```bash
uv run python - <<'PY'
import duckdb

print(
    duckdb.execute(
        """
        SELECT article_id, company_name, published_date, arr_usd
        FROM read_csv_auto('data/30_gold/exports/ai_articles_enriched.csv')
        LIMIT 5
        """
    ).fetchdf()
)
PY
```

## Explore in notebooks

Sample ARR, company, and similarity queries live in [`adhoc/`](adhoc/README.md). Those notebooks read the warehouse. They do not run the pipeline.
