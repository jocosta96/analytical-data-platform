"""Pandas engine that writes the company dimension and its CSV."""

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime

import pandas as pd

from analytical_data_platform.contracts.gold import (
    CompanyGoldLoad,
    CompanyGoldRequest,
    CompanyGoldStats,
)
from analytical_data_platform.engines.duckdb_gold import (
    checksum_frame,
    read_table,
    replace_table,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import (
    DIM_COMPANY,
    DIM_COMPANY_FIELDS,
    SILVER_COMPANY_COLUMNS,
)
from analytical_data_platform.rules.companies import company_id_for

logger = logging.getLogger(__name__)
_SILVER_COMPANIES = "companies"


class PandasCompanyGold(CompanyGoldLoad):
    """Build ``dim_company`` from silver companies."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def load(self, request: CompanyGoldRequest) -> CompanyGoldStats:
        loaded_at = self._clock()
        source = read_table(
            request.silver_database_path,
            _SILVER_COMPANIES,
            SILVER_COMPANY_COLUMNS,
        )
        companies = _dimension(source)
        _stored, checksum = replace_table(
            request.warehouse_path,
            DIM_COMPANY,
            companies,
            DIM_COMPANY_FIELDS,
            "company_id",
        )
        write_csv(
            companies.sort_values("company_id", kind="mergesort"),
            request.export_path,
        )
        stats = CompanyGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            table_checksum=checksum,
            silver_checksum=checksum_frame(source, "company_id"),
            loaded_at=loaded_at,
            company_count=len(companies),
        )
        logger.info(
            "gold company dimension loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "company_count": stats.company_count,
            },
        )
        return stats


def _dimension(source: pd.DataFrame) -> pd.DataFrame:
    if source.empty:
        return pd.DataFrame(columns=list(SILVER_COMPANY_COLUMNS)).reindex(
            columns=[name for name, _dtype in DIM_COMPANY_FIELDS]
        )
    frame = source.drop_duplicates(subset=["company_id"], keep="last")
    return pd.DataFrame(
        {
            "company_id": [
                company_id_for(str(name)) for name in frame["company_name"].tolist()
            ],
            "company_name": frame["company_name"].astype("string"),
            "industry": frame["industry"].astype("string"),
            "founded_year": pd.to_numeric(
                frame["founded_year"], errors="coerce"
            ).astype("Int64"),
            "headquarters": frame["headquarters"].astype("string"),
            "employee_count": pd.to_numeric(
                frame["employee_count"], errors="coerce"
            ).astype("Int64"),
            "is_public": frame["is_public"].astype("boolean"),
            "stock_ticker": frame["stock_ticker"].astype("string"),
        }
    )


def parse_aliases(value: object) -> tuple[str, ...]:
    """Parse the silver alias JSON into alias strings."""
    if value is None:
        return ()
    try:
        if pd.isna(value):
            return ()
    except (TypeError, ValueError):
        return ()
    text = str(value).strip()
    if text == "":
        return ()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return (text,)
    if not isinstance(parsed, list):
        return ()
    return tuple(str(item) for item in parsed if str(item).strip())
