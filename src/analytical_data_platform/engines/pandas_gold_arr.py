"""Pandas engine that writes ARR observations, views, and their CSVs."""

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal

import pandas as pd

from analytical_data_platform.contracts.gold import (
    ArrGoldLoad,
    ArrGoldRequest,
    ArrGoldStats,
)
from analytical_data_platform.engines.duckdb_dead_letters import (
    PHASE_GOLD,
    DeadLetter,
    replace_dead_letter_slice,
)
from analytical_data_platform.engines.duckdb_gold import (
    checksum_frame,
    merge_fact_arr,
    read_table,
    read_view,
    replace_arr_views,
    replace_table,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import (
    DIM_ARTICLE,
    DIM_ARTICLE_COLUMNS,
    FACT_ARR,
    FACT_ARR_COLUMNS,
    FACT_ARR_FIELDS,
)
from analytical_data_platform.rules.arr import (
    arr_rejection_reason,
    is_valid_arr,
    observation_id_for,
)

logger = logging.getLogger(__name__)


class PandasArrGold(ArrGoldLoad):
    """Keep one observation for each article with a valid ARR."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def load(self, request: ArrGoldRequest) -> ArrGoldStats:
        loaded_at = self._clock()
        articles = read_table(request.warehouse_path, DIM_ARTICLE, DIM_ARTICLE_COLUMNS)
        observations = _observations(articles, request.batch_id, loaded_at)
        if request.full_refresh:
            _incoming, checksum = replace_table(
                request.warehouse_path,
                FACT_ARR,
                observations,
                FACT_ARR_FIELDS,
                "observation_id",
            )
        else:
            checksum = merge_fact_arr(request.warehouse_path, observations)
        replace_arr_views(request.warehouse_path)
        stored = read_table(request.warehouse_path, FACT_ARR, tuple(FACT_ARR_COLUMNS))
        latest = read_view(request.warehouse_path, "SELECT * FROM latest_company_arr")
        quarterly = read_view(
            request.warehouse_path, "SELECT * FROM quarterly_company_arr"
        )
        dead_count, dead_checksum = replace_dead_letter_slice(
            request.dead_letter_path,
            phase=PHASE_GOLD,
            dataset=FACT_ARR,
            records=_rejected_letters(articles, request, loaded_at),
        )
        write_csv(
            stored.sort_values("observation_id", kind="mergesort"),
            request.fact_export_path,
        )
        write_csv(
            latest.sort_values(["company_id", "article_id"], kind="mergesort"),
            request.latest_export_path,
        )
        write_csv(
            quarterly.sort_values(
                ["company_id", "year", "quarter"],
                kind="mergesort",
            ),
            request.quarterly_export_path,
        )
        companies = {
            company_id
            for company_id in stored["company_id"].tolist()
            if company_id is not None and not _missing(company_id)
        }
        stats = ArrGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            fact_export_path=request.fact_export_path,
            latest_export_path=request.latest_export_path,
            quarterly_export_path=request.quarterly_export_path,
            table_checksum=checksum,
            article_checksum=checksum_frame(articles, "article_id"),
            loaded_at=loaded_at,
            observation_count=len(stored),
            companies_with_observations=len(companies),
            latest_count=len(latest),
            quarterly_count=len(quarterly),
            dead_letter_path=request.dead_letter_path,
            dead_letter_checksum=dead_checksum,
            dead_letter_count=dead_count,
        )
        logger.info(
            "gold ARR observations loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "observation_count": stats.observation_count,
                "latest_count": stats.latest_count,
                "quarterly_count": stats.quarterly_count,
            },
        )
        return stats


def _rejected_letters(
    articles: pd.DataFrame,
    request: ArrGoldRequest,
    recorded_at: datetime,
) -> list[DeadLetter]:
    if articles.empty:
        return []
    letters: list[DeadLetter] = []
    for article_id, status, amount in zip(
        articles["article_id"].tolist(),
        articles["revenue_parse_status"].tolist(),
        articles["arr_usd"].tolist(),
        strict=True,
    ):
        if is_valid_arr(status, amount):
            continue
        reason = arr_rejection_reason(status)
        payload = {
            "article_id": str(article_id),
            "revenue_parse_status": None if _missing(status) else str(status),
        }
        letters.append(
            DeadLetter(
                reason_code=reason,
                entity_id=str(article_id),
                batch_id=request.batch_id,
                pipeline_id=request.pipeline_id,
                execution_date=request.execution_date,
                recorded_at=recorded_at,
                payload=json.dumps(
                    payload, sort_keys=True, separators=(",", ":"), allow_nan=False
                ),
            )
        )
    return letters


def _observations(
    articles: pd.DataFrame, batch_id: str, created_at: datetime
) -> pd.DataFrame:
    columns = [name for name, _dtype in FACT_ARR_FIELDS]
    if articles.empty:
        return pd.DataFrame(columns=columns)
    mask = [
        is_valid_arr(status, amount)
        for status, amount in zip(
            articles["revenue_parse_status"].tolist(),
            articles["arr_usd"].tolist(),
            strict=True,
        )
    ]
    valid = articles.loc[mask].reset_index(drop=True)
    if valid.empty:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame(
        {
            "observation_id": [
                observation_id_for(str(article_id))
                for article_id in valid["article_id"].tolist()
            ],
            "company_id": valid["company_id"].astype("string"),
            "article_id": valid["article_id"].astype("string"),
            "observation_date": [
                _date(value) for value in valid["published_date"].tolist()
            ],
            "arr_usd": pd.to_numeric(valid["arr_usd"], errors="coerce").astype("Int64"),
            "original_revenue": valid["original_revenue"].astype("string"),
            "original_currency": valid["revenue_currency"].astype("string"),
            "conversion_rate": [
                _rate(value) for value in valid["conversion_rate"].tolist()
            ]
            if "conversion_rate" in valid.columns
            else [None] * len(valid),
            "batch_id": batch_id,
            "created_at": created_at,
        }
    )


def _date(value: object) -> object:
    if _missing(value):
        return None
    if hasattr(value, "date") and not isinstance(value, type):
        try:
            return value.date()  # type: ignore[union-attr]
        except (AttributeError, ValueError):
            return value
    return value


def _rate(value: object) -> Decimal | None:
    if _missing(value):
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _missing(value: object) -> bool:
    if value is None:
        return True
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return bool(missing) if isinstance(missing, bool) else False
