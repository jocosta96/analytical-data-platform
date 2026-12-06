# analytical-data-platform
Transform unreliable source data into trustworthy analytical datasets while preserving lineage, handling incremental ingestion, and supporting future use cases.

## Local Airflow and Marquez

```bash
docker compose up --build
```

Airflow UI: `http://localhost:8080` (user and password from `.env`).
Marquez UI: `http://localhost:3000`.

`dags/` and `src/` are bind-mounted. The library is installed editable, so Python and DAG edits apply on the next task run. Rebuild the image after changing `pyproject.toml` or `uv.lock`.
