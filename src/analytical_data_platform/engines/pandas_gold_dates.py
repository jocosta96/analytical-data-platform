"""Pandas engine that writes the date dimension and its CSV."""

import logging
from collections.abc import Callable
from datetime import UTC, datetime

import pandas as pd

from analytical_data_platform.contracts.gold import (
    DateGoldLoad,
    DateGoldRequest,
    DateGoldStats,
)
from analytical_data_platform.engines.duckdb_gold import (
    checksum_frame,
    read_table,
    replace_table,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import DIM_DATE, DIM_DATE_FIELDS
from analytical_data_platform.rules.dates import coerce_date, publication_parts

logger = logging.getLogger(__name__)
_SILVER_ARTICLES = "articles"


class PandasDateGold(DateGoldLoad):
    """Build ``dim_date`` from the publication dates on silver articles."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def load(self, request: DateGoldRequest) -> DateGoldStats:
        loaded_at = self._clock()
        source = read_table(
            request.silver_database_path,
            _SILVER_ARTICLES,
            ("article_id", "published_date"),
        )
        dates = _dimension(source)
        _stored, checksum = replace_table(
            request.warehouse_path,
            DIM_DATE,
            dates,
            DIM_DATE_FIELDS,
            "date_day",
        )
        write_csv(
            dates.sort_values("date_day", kind="mergesort"),
            request.export_path,
        )
        stats = DateGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            table_checksum=checksum,
            silver_checksum=checksum_frame(source, "article_id"),
            loaded_at=loaded_at,
            date_count=len(dates),
        )
        logger.info(
            "gold date dimension loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "date_count": stats.date_count,
            },
        )
        return stats


def _dimension(source: pd.DataFrame) -> pd.DataFrame:
    columns = [name for name, _dtype in DIM_DATE_FIELDS]
    if source.empty:
        return pd.DataFrame(columns=columns)
    days = []
    seen: set[object] = set()
    for value in source["published_date"].tolist():
        day = coerce_date(value)
        if day is None or day in seen:
            continue
        seen.add(day)
        days.append(day)
    if not days:
        return pd.DataFrame(columns=columns)
    parts = [publication_parts(day) for day in days]
    return pd.DataFrame(
        {
            "date_day": days,
            "year": pd.Series([item[0] for item in parts], dtype="Int64"),
            "quarter": pd.Series([item[1] for item in parts], dtype="Int64"),
            "month": pd.Series([item[2] for item in parts], dtype="Int64"),
        }
    )
