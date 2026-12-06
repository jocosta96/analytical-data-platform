# Extends the Airflow reference image instead of replacing its virtualenv.
# The reference image already provides Celery, the FAB auth manager, Postgres,
# Redis, and OpenLineage. A separate virtualenv on PATH would hide those.
FROM apache/airflow:3.4.0-python3.11

USER airflow

ARG AIRFLOW_VERSION=3.4.0

WORKDIR /opt/airflow/project

# Dependency layer. Source edits do not invalidate this layer.
COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
RUN sentence_transformers_version="$(awk -F'"' '/^name = "sentence-transformers"$/ {getline; print $2; exit}' uv.lock)" \
    && uv pip install --no-cache \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "sentence-transformers==${sentence_transformers_version}" \
        "pandas" \
        "pyarrow" \
        "duckdb" \
        "rapidfuzz" \
        --constraint "${HOME}/constraints.txt"

# Editable install. The .pth file points at /opt/airflow/project/src, which
# Compose bind-mounts from the host, so library edits do not need a rebuild.
COPY --chown=airflow:0 src ./src
RUN uv pip install --no-cache --no-deps --editable /opt/airflow/project

COPY --chown=airflow:0 dags/ /opt/airflow/dags/

WORKDIR /opt/airflow

RUN python -c "import airflow; print('Airflow:', airflow.__version__)" \
    && python -c "import airflow.providers.celery; print('Celery provider: OK')" \
    && python -c "import airflow.providers.openlineage; print('OpenLineage provider: OK')" \
    && python -c "import analytical_data_platform; print('Library: OK')"
