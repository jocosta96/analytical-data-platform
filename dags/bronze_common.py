"""Shared settings for YipitData bronze ingestion DAGs."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

BRONZE_DAG_START_DATE = datetime(2026, 12, 1, tzinfo=UTC)
BRONZE_DAG_DEFAULT_ARGS = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


def bronze_data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT", "/opt/airflow/data"))
