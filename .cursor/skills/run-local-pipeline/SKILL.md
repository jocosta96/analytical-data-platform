---
name: run-local-pipeline
description: >-
  Run, test, lint, or start the local Airflow and Marquez stack. Use when the
  user asks to run the pipeline, run pytest, run ruff, or start docker compose,
  and after an implementation before claiming it works.
---

# Run the local pipeline

Commands come from `README.md`, `pyproject.toml`, and `.github/workflows/ci-cd.yml`. Codacy stays in `.cursor/rules/codacy.mdc`.

## Steps

1. Use Python 3.11. Install with `uv sync --locked`. Rebuild the image only after `pyproject.toml` or `uv.lock` changes.
2. Lint with `uv run ruff check .`.
3. Test with `uv run pytest`. Narrow to `tests/unit`, `tests/contract`, or `tests/integration`. CI coverage is `uv run pytest --cov=src --cov-report=xml`. Pytest already puts `dags` on `pythonpath`.
4. Do not change or delete tests to get a green run.
5. Start the stack with `docker compose up --build`. Airflow is `http://localhost:8080` (credentials in `.env`). Marquez is `http://localhost:3000`. `dags/` and `src/` are bind-mounted; the library is installed editable.
6. Bronze DAGs are `yipitdata_bronze_articles` and `yipitdata_bronze_companies`. Inside the container, `DATA_ROOT` defaults to `/opt/airflow/data`.
