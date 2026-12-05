# ============================================================
# Stage 1: uv Dependency Builder
# ============================================================
FROM python:3.11-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /uvx /bin/

# Tell uv to create the venv at /opt/venv and copy files (no symlinks)
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# Install dependencies first for Docker layer caching
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project --no-dev

# Copy README and source code, then install the project into /opt/venv
COPY README.md ./
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev

# ============================================================
# Stage 2: Final Airflow Runtime Image
# ============================================================
FROM apache/airflow:3.4.0-python3.11

ENV AIRFLOW_HOME=/opt/airflow \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:${PATH}" \
    PYTHONNOUSERSITE=1 \
    PYTHONPATH=""

USER root

# Install minimal system utilities (curl for healthchecks/API calls)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Copy the uv-built virtual environment and your DAGs
COPY --from=builder --chown=airflow:0 /opt/venv /opt/venv
COPY --chown=airflow:0 dags/ ${AIRFLOW_HOME}/dags/

USER airflow

# ============================================================
# Runtime validation
# ============================================================
RUN python -c "import airflow; print('Airflow:', airflow.__version__)" \
    && python -c "import airflow.providers.openlineage; print('OpenLineage provider: OK')"
