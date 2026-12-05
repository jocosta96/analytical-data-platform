# ============================================================
# Stage 1: Java 17 Runtime
# ============================================================
FROM eclipse-temurin:17-jre AS java

# ============================================================
# Stage 2: uv Dependency Builder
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
# Stage 3: Final Airflow Runtime Image
# ============================================================
FROM apache/airflow:3.4.0-python3.11

ENV JAVA_HOME=/opt/java/openjdk \
    AIRFLOW_HOME=/opt/airflow \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:/opt/java/openjdk/bin:${PATH}" \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONNOUSERSITE=1 \
    PYTHONPATH="" \
    SPARK_HOME=""


USER root

# Copy Java 17 runtime
COPY --from=java /opt/java/openjdk /opt/java/openjdk

# Install system utilities required by Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Copy the uv-built virtual environment and your project code
COPY --from=builder --chown=airflow:0 /opt/venv /opt/venv
COPY --chown=airflow:0 dags/ ${AIRFLOW_HOME}/dags/

USER airflow

# ============================================================
# Runtime validation
# ============================================================
RUN java -version \
    && python -c "import pyspark; assert pyspark.__version__.startswith('4.0'); print('PySpark:', pyspark.__version__)" \
    && python -c "from pyspark.sql import SparkSession; print('Spark imports: OK')" \
    && python -c "import delta; from delta.tables import DeltaTable; print('Delta Lake imports: OK')" \
    && python -c "from importlib.metadata import version; assert version('delta-spark').startswith('4.0'); print('Delta:', version('delta-spark'))"
